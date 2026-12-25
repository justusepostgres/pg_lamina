"""Tier 2 (Boundary, Corner-Case, Corruption & Negative) E2E tests for F1..F13."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tomllib
import uuid

from . import helpers, oracle
from .isolation import VerusTestContext, sql_literal
from .pg_client import PostgresSession, PsqlError, pg_isready
from .registry import test_case


# ---------------------------------------------------------------------------
# Helpers local to Tier 2 tests
# ---------------------------------------------------------------------------

_FORBIDDEN_LAMINA_CORE_CRATES = frozenset(
    {
        "pgrx",
        "arrow",
        "arrow-json",
        "parquet",
        "sqlparser",
        "rayon",
        "zstd",
        "lz4_flex",
        "regex",
        "memchr",
        "serde",
        "serde_json",
        "ahash",
        "hashbrown",
        "mimalloc",
        "tokio",
        "datafusion",
    }
)


def _strip_rust_comments(src: str, *, mask_literals: bool = False) -> str:
    """Unified Rust lexer: strip // and nested /* ... */ comments, preserving line numbers.

    When mask_literals=True, string/raw-string/byte-string/C-string literals are replaced
    with '""' (+ preserved newlines) and char/byte-char literals with "' '".
    """
    src = src.replace("\r\n", "\n")
    out: list[str] = []
    n = len(src)
    i = 0
    while i < n:
        # Line comment // ...
        if src[i : i + 2] == "//":
            while i < n and src[i] != "\n":
                i += 1
            continue

        # Nested block comment /* ... */
        if src[i : i + 2] == "/*":
            i += 2
            cdepth = 1
            nl = 0
            while i < n and cdepth > 0:
                if src[i : i + 2] == "/*":
                    cdepth += 1
                    i += 2
                elif src[i : i + 2] == "*/":
                    cdepth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        nl += 1
                    i += 1
            out.append(" " + ("\n" * nl))
            continue

        prev_is_ident = i > 0 and (src[i - 1].isalnum() or src[i - 1] == "_")

        # Raw strings: r"...", r#"..."#, br"...", br#"..."#, cr"...", cr#"..."#
        # Note: r#ident (e.g. r#match, r#assume) has src[j] != '"' and falls through cleanly.
        raw_prefix = 0
        if not prev_is_ident:
            if src[i : i + 2] in ("br", "cr") and i + 2 < n and src[i + 2] in ('"', "#"):
                raw_prefix = 2
            elif src[i] == "r" and i + 1 < n and src[i + 1] in ('"', "#"):
                raw_prefix = 1
        if raw_prefix:
            j = i + raw_prefix
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                closing = '"' + ("#" * hashes)
                end_pos = src.find(closing, j + 1)
                end_idx = n if end_pos == -1 else end_pos + len(closing)
                lit = src[i:end_idx]
                out.append('""' + ("\n" * lit.count("\n")) if mask_literals else lit)
                i = end_idx
                continue

        # Normal / byte / C string literals: "...", b"...", c"..."
        is_prefixed_str = not prev_is_ident and src[i : i + 2] in ('b"', 'c"')
        if is_prefixed_str or src[i] == '"':
            start = i
            i += 2 if is_prefixed_str else 1
            while i < n:
                if src[i] == "\\":
                    i += 2 if i + 1 < n else 1
                elif src[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
            lit = src[start:i]
            out.append('""' + ("\n" * lit.count("\n")) if mask_literals else lit)
            continue

        # Char / byte-char literals ('x', '\'', '\x22', '\u{...}', b'"') vs lifetimes ('a)
        is_byte_char = not prev_is_ident and src[i : i + 2] == "b'"
        if is_byte_char or src[i] == "'":
            q = i + (1 if is_byte_char else 0)
            if q + 1 < n and src[q + 1] == "\\":
                j = q + 2
                if j < n:
                    j += 1
                while j < n and src[j] not in ("'", "\n", "\r") and (j - (q + 2)) <= 12:
                    j += 1
                if j < n and src[j] == "'":
                    lit = src[i : j + 1]
                    out.append("' '" if mask_literals else lit)
                    i = j + 1
                    continue
            elif q + 2 < n and src[q + 2] == "'" and src[q + 1] not in ("'", "\\", "\n", "\r"):
                lit = src[i : q + 3]
                out.append("' '" if mask_literals else lit)
                i = q + 3
                continue
            out.append(src[i])
            i += 1
            continue

        out.append(src[i])
        i += 1

    return "".join(out)


_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_MACRO_RULES_RE = re.compile(r"macro_rules\s*!")
_MACRO_NAME_RE = re.compile(r"(?:r#)?[A-Za-z_][A-Za-z0-9_]*")
_VERUS_MACRO_RE = re.compile(r"verus\s*!")
_ACTIVE_VERUS_CFGS = frozenset({"verus_keep_ghost"})
_INACTIVE_VERUS_CFGS = frozenset({"test", "doctest"})
_VERUS_SPEC_KW = frozenset(
    {
        "requires",
        "recommends",
        "ensures",
        "decreases",
        "opens_invariants",
        "unwind",
        "no_unwind",
    }
)
_VERUS_SPEC_CONT_KW = _VERUS_SPEC_KW | frozenset({"else", "is", "matches", "as"})
_VERUS_FN_MOD_WORDS = frozenset(
    {
        "pub",
        "open",
        "closed",
        "uninterp",
        "spec",
        "proof",
        "exec",
        "const",
        "unsafe",
        "async",
        "extern",
        "ghost",
        "tracked",
        "broadcast",
        "default",
    }
)


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def _is_raw_ident_at(text: str, pos: int) -> bool:
    return (
        pos >= 2
        and text[pos - 2 : pos] == "r#"
        and (pos == 2 or not _is_ident_char(text[pos - 3]))
    )


def _is_member_or_path_access(text: str, pos: int) -> bool:
    k = pos - 1
    while k >= 0 and text[k].isspace():
        k -= 1
    if k >= 0 and text[k] == ".":
        return True
    if k >= 1 and text[k - 1 : k + 1] == "::":
        return True
    return False


def _is_kw_blocked(text: str, pos: int) -> bool:
    return _is_raw_ident_at(text, pos) or _is_member_or_path_access(text, pos)


def _skip_balanced_delim(text: str, pos: int, open_ch: str, close_ch: str) -> int:
    n = len(text)
    depth = 1
    j = pos + 1
    while j < n and depth > 0:
        if text[j] == open_ch:
            depth += 1
        elif text[j] == close_ch:
            depth -= 1
        j += 1
    return j


_ATTR_DELIM_CLOSE = {"(": ")", "[": "]", "{": "}"}
_IDENT_OR_RAW_RE = re.compile(r"(?:r#)?[A-Za-z_][A-Za-z0-9_]*")
_ATTR_CALL_HEAD_RE = re.compile(
    r"^((?:r#)?[A-Za-z_][A-Za-z0-9_]*(?:\s*::\s*(?:r#)?[A-Za-z_][A-Za-z0-9_]*)*)\s*([(\[{])"
)


def _unwrap_attr_call(attr_body: str) -> tuple[list[str], str] | None:
    """If `attr_body` is `path(...)`, `path[...]`, or `path{...}`, return `(segs, inner)`."""
    s = attr_body.strip().lstrip(":").strip()
    m = _ATTR_CALL_HEAD_RE.match(s)
    if not m:
        return None
    open_ch = m.group(2)
    close_ch = _ATTR_DELIM_CLOSE[open_ch]
    open_p = m.end() - 1
    end_p = _skip_balanced_delim(s, open_p, open_ch, close_ch)
    if end_p != len(s) or not s.endswith(close_ch):
        return None
    segs = [_strip_raw_ident(seg) for seg in m.group(1).split("::") if seg.strip()]
    return segs, s[open_p + 1 : end_p - 1]


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    paren = 0
    brack = 0
    brace = 0
    start = 0
    for idx, ch in enumerate(text):
        if ch == "(":
            paren += 1
        elif ch == ")":
            paren = max(0, paren - 1)
        elif ch == "[":
            brack += 1
        elif ch == "]":
            brack = max(0, brack - 1)
        elif ch == "{":
            brace += 1
        elif ch == "}":
            brace = max(0, brace - 1)
        elif ch == "," and paren == 0 and brack == 0 and brace == 0:
            parts.append(text[start:idx])
            start = idx + 1
    parts.append(text[start:])
    return parts


def _eval_cfg_expr(expr: str, *, verus_keep_ghost: bool = True) -> bool | None:
    """3-valued cfg predicate evaluator (`True`, `False`, or `None`=Unknown)."""
    s = expr.strip()
    if not s:
        return None
    m = _IDENT_OR_RAW_RE.match(s)
    if not m:
        return None
    raw_name = m.group(0)
    name = _strip_raw_ident(raw_name)
    rest = s[m.end() :].strip()
    if not rest:
        if raw_name == "true":
            return True
        if raw_name == "false":
            return False
        if name in _ACTIVE_VERUS_CFGS:
            return verus_keep_ghost
        if name in _INACTIVE_VERUS_CFGS:
            return False
        return None
    if rest[0] in _ATTR_DELIM_CLOSE:
        open_ch = rest[0]
        close_ch = _ATTR_DELIM_CLOSE[open_ch]
        end_p = _skip_balanced_delim(rest, 0, open_ch, close_ch)
        if end_p != len(rest) or not rest.endswith(close_ch):
            return None
        inner = rest[1:-1]
        args = [a for a in _split_top_level_commas(inner) if a.strip()]
        if name == "not":
            if len(args) != 1:
                return None
            val = _eval_cfg_expr(args[0], verus_keep_ghost=verus_keep_ghost)
            return None if val is None else (not val)
        if name == "all":
            vals = [_eval_cfg_expr(a, verus_keep_ghost=verus_keep_ghost) for a in args]
            if any(v is False for v in vals):
                return False
            if all(v is True for v in vals):
                return True
            return None
        if name == "any":
            vals = [_eval_cfg_expr(a, verus_keep_ghost=verus_keep_ghost) for a in args]
            if any(v is True for v in vals):
                return True
            if all(v is False for v in vals):
                return False
            return None
        return None
    if rest.startswith("="):
        if name == "feature":
            return False
        return None
    return None


def _is_dead_cfg_attr_body(attr_body: str, *, verus_keep_ghost: bool | None = None) -> bool:
    """Return True if a `#[...]` body is a dead/unknown `cfg(...)` or `cfg_attr(..., cfg(...))`.

    When `verus_keep_ghost is None`, requires the item to be live under BOTH Verus
    (`verus_keep_ghost=True`) AND production rustc (`verus_keep_ghost=False`).
    """
    if verus_keep_ghost is None:
        return (
            _is_dead_cfg_attr_body(attr_body, verus_keep_ghost=True)
            or _is_dead_cfg_attr_body(attr_body, verus_keep_ghost=False)
        )
    unwrapped = _unwrap_attr_call(attr_body)
    if unwrapped is None:
        return False
    segs, inner = unwrapped
    if not segs:
        return False
    head_name = segs[-1]
    if head_name == "cfg":
        return _eval_cfg_expr(inner, verus_keep_ghost=verus_keep_ghost) is not True
    if head_name == "cfg_attr":
        parts = _split_top_level_commas(inner)
        if parts and _eval_cfg_expr(parts[0], verus_keep_ghost=verus_keep_ghost) is not False:
            return any(_is_dead_cfg_attr_body(p, verus_keep_ghost=verus_keep_ghost) for p in parts[1:])
    return False


def _extract_fn_header_and_end(text: str, fn_start: int) -> tuple[str, int, bool]:
    """Extract (header_before_body_brace, index_after_body_or_semi, has_body) for a Verus fn."""
    n = len(text)
    j = fn_start
    p = 0
    b = 0
    in_spec = False
    while j < n:
        c = text[j]
        if c == "(":
            p += 1
            j += 1
        elif c == ")":
            p = max(0, p - 1)
            j += 1
        elif c == "[":
            b += 1
            j += 1
        elif c == "]":
            b = max(0, b - 1)
            j += 1
        elif p == 0 and b == 0:
            if c == ";":
                return text[fn_start:j], j + 1, False
            if c == "{":
                end_b = _skip_balanced_delim(text, j, "{", "}")
                if not in_spec:
                    return text[fn_start:j], end_b, True
                k = end_b
                while k < n and text[k].isspace():
                    k += 1
                if k < n:
                    if text[k] in (",", "{", ".", "+", "-", "*", "/", "%", "&", "|", "^", "<", ">", "=", "!"):
                        j = end_b
                        continue
                    m_w = _WORD_RE.match(text, k)
                    if m_w and m_w.group(0) in _VERUS_SPEC_CONT_KW and not _is_kw_blocked(text, k):
                        j = end_b
                        continue
                return text[fn_start:j], end_b, True
            if c.isalpha() or c == "_":
                m_w = _WORD_RE.match(text, j)
                w = m_w.group(0)
                if w in _VERUS_SPEC_KW and not _is_kw_blocked(text, j):
                    in_spec = True
                j += len(w)
                continue
            j += 1
        else:
            j += 1
    return text[fn_start:], n, False


def _strip_dead_cfg_and_macros(masked: str) -> str:
    """Strip macro_rules! bodies and inactive #[cfg(...)] items from comment/literal-masked Rust."""
    n = len(masked)
    out: list[str] = []
    i = 0
    brace_depth = 0

    while i < n:
        prev_ident = i > 0 and _is_ident_char(masked[i - 1])
        if not prev_ident and masked[i] == "m" and not _is_kw_blocked(masked, i):
            m_mac = _MACRO_RULES_RE.match(masked, i)
            if m_mac:
                j = m_mac.end()
                while j < n and masked[j].isspace():
                    j += 1
                m_name = _MACRO_NAME_RE.match(masked, j)
                if m_name:
                    j = m_name.end()
                    while j < n and masked[j].isspace():
                        j += 1
                    if j < n and masked[j] in ("{", "(", "["):
                        op = masked[j]
                        cl = {"{": "}", "(": ")", "[": "]"}[op]
                        end_m = _skip_balanced_delim(masked, j, op, cl)
                        if op in ("(", "["):
                            k = end_m
                            while k < n and masked[k].isspace():
                                k += 1
                            if k < n and masked[k] == ";":
                                end_m = k + 1
                        out.append("\n" * masked[i:end_m].count("\n") + " ")
                        i = end_m
                        continue

        if masked[i] == "#":
            j = i + 1
            while j < n and masked[j].isspace():
                j += 1
            if j < n and masked[j] == "!":
                jj = j + 1
                while jj < n and masked[jj].isspace():
                    jj += 1
                if jj < n and masked[jj] == "[":
                    attr_end = _skip_balanced_delim(masked, jj, "[", "]")
                    attr_body = masked[jj + 1 : attr_end - 1]
                    if _is_dead_cfg_attr_body(attr_body):
                        depth = 0
                        k = attr_end
                        while k < n:
                            if masked[k] == "{":
                                depth += 1
                            elif masked[k] == "}":
                                if depth == 0:
                                    break
                                depth -= 1
                            k += 1
                        out.append("\n" * masked[i:k].count("\n") + " ")
                        i = k
                        continue
            elif j < n and masked[j] == "[":
                attr_end = _skip_balanced_delim(masked, j, "[", "]")
                attr_body = masked[j + 1 : attr_end - 1]
                if _is_dead_cfg_attr_body(attr_body):
                    k = attr_end
                    while k < n:
                        while k < n and masked[k].isspace():
                            k += 1
                        if k < n and masked[k] == "#":
                            kk = k + 1
                            while kk < n and masked[kk].isspace():
                                kk += 1
                            if kk < n and masked[kk] == "[":
                                k = _skip_balanced_delim(masked, kk, "[", "]")
                                continue
                        break
                    is_top_level_use = (
                        brace_depth == 0
                        and not _is_dead_cfg_attr_body(attr_body, verus_keep_ghost=True)
                        and bool(re.match(r"(?:pub(?:\s*\([^)]*\))?\s+)?use\b", masked[k:]))
                    )
                    if not is_top_level_use:
                        _, item_end, _ = _extract_fn_header_and_end(masked, k)
                        out.append("\n" * masked[i:item_end].count("\n") + " ")
                        i = item_end
                        continue

        ch = masked[i]
        if ch == "{":
            brace_depth += 1
        elif ch == "}":
            brace_depth = max(0, brace_depth - 1)
        out.append(ch)
        i += 1
    return "".join(out)


def _extract_ensures_body(hdr: str) -> str | None:
    """Extract the top-level `ensures` clause body from a Verus fn header."""
    n = len(hdr)
    i = 0
    paren = 0
    brack = 0
    brace = 0
    seen_params = False
    ens_start = -1
    ens_end = n
    while i < n:
        ch = hdr[i]
        if ch == "(":
            paren += 1
            i += 1
        elif ch == ")":
            paren = max(0, paren - 1)
            if paren == 0:
                seen_params = True
            i += 1
        elif ch == "[":
            brack += 1
            i += 1
        elif ch == "]":
            brack = max(0, brack - 1)
            i += 1
        elif ch == "{":
            brace += 1
            i += 1
        elif ch == "}":
            brace = max(0, brace - 1)
            i += 1
        elif seen_params and paren == 0 and brack == 0 and brace == 0 and (ch.isalpha() or ch == "_"):
            m_w = _WORD_RE.match(hdr, i)
            w = m_w.group(0)
            if not _is_kw_blocked(hdr, i):
                if w == "ensures" and ens_start == -1:
                    ens_start = m_w.end()
                elif ens_start != -1 and w in _VERUS_SPEC_KW:
                    ens_end = i
                    break
            i = m_w.end()
        else:
            i += 1
    if ens_start == -1:
        return None
    return hdr[ens_start:ens_end]


def _is_nontrivial_ensures(ens_body: str | None) -> bool:
    """Verify an `ensures` clause is present and not a constant boolean/literal tautology."""
    if ens_body is None:
        return False
    cleaned = re.sub(r"\b(?:true|false)\b", "", ens_body)
    cleaned = re.sub(r"(?:<==>|==>|&&|\|\||==|!=|[!^&|(),;{}\s])+", "", cleaned)
    if not cleaned:
        return False
    return bool(re.search(r"\b(?!true\b|false\b)[A-Za-z_][A-Za-z0-9_]*\b", ens_body))


def _parse_verus_scope_with_bodies(
    text: str,
) -> tuple[dict[str, list[tuple[str, str, bool, str]]], set[str], list[tuple[str, str]]]:
    """Parse top-level declarations inside a Verus scope, retaining function bodies."""
    n = len(text)
    i = 0
    fns: dict[str, list[tuple[str, str, bool, str]]] = {}
    types: set[str] = set()
    impls: list[tuple[str, str]] = []
    mod_tokens: list[str] = []

    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
            continue
        if c == "#":
            j = i + 1
            if j < n and text[j] == "!":
                j += 1
            while j < n and text[j].isspace():
                j += 1
            if j < n and text[j] == "[":
                i = _skip_balanced_delim(text, j, "[", "]")
                continue
            i += 1
            continue
        if c == "(":
            i = _skip_balanced_delim(text, i, "(", ")")
            continue
        if c == "[":
            i = _skip_balanced_delim(text, i, "[", "]")
            continue
        if c == "{":
            i = _skip_balanced_delim(text, i, "{", "}")
            mod_tokens.clear()
            continue
        if c == ";":
            mod_tokens.clear()
            i += 1
            continue
        if c.isalpha() or c == "_":
            m_w = _WORD_RE.match(text, i)
            w = m_w.group(0)
            blocked = _is_kw_blocked(text, i)
            if not blocked and w in _VERUS_FN_MOD_WORDS:
                mod_tokens.append(w)
                i = m_w.end()
                k = i
                while k < n and text[k].isspace():
                    k += 1
                if w == "pub" and k < n and text[k] == "(":
                    i = _skip_balanced_delim(text, k, "(", ")")
                continue
            if not blocked and w == "fn":
                j = m_w.end()
                while j < n and text[j].isspace():
                    j += 1
                m_name = _MACRO_NAME_RE.match(text, j)
                if m_name:
                    fn_name = m_name.group(0)
                    hdr, end_pos, has_body = _extract_fn_header_and_end(text, i)
                    fn_body = text[i + len(hdr) : end_pos] if has_body else ""
                    if "spec" in mod_tokens:
                        kind = "spec"
                    elif "proof" in mod_tokens:
                        kind = "proof"
                    else:
                        kind = "exec"
                    fns.setdefault(fn_name, []).append((kind, hdr, has_body, fn_body))
                    mod_tokens.clear()
                    i = end_pos
                    continue
            if not blocked and w in ("struct", "enum"):
                j = m_w.end()
                while j < n and text[j].isspace():
                    j += 1
                m_name = _MACRO_NAME_RE.match(text, j)
                if m_name:
                    types.add(m_name.group(0))
                    i = m_name.end()
                else:
                    i = j
                mod_tokens.clear()
                while i < n:
                    if text[i] == ";":
                        i += 1
                        break
                    if text[i] == "{":
                        i = _skip_balanced_delim(text, i, "{", "}")
                        break
                    i += 1
                continue
            if not blocked and w == "impl":
                j = m_w.end()
                p = 0
                b = 0
                while j < n:
                    ch = text[j]
                    if ch == "(":
                        p += 1
                    elif ch == ")":
                        p = max(0, p - 1)
                    elif ch == "[":
                        b += 1
                    elif ch == "]":
                        b = max(0, b - 1)
                    elif ch == "{" and p == 0 and b == 0:
                        break
                    j += 1
                impl_hdr = text[i:j].strip()
                if j < n and text[j] == "{":
                    end_b = _skip_balanced_delim(text, j, "{", "}")
                    impls.append((impl_hdr, text[j + 1 : end_b - 1]))
                    i = end_b
                else:
                    i = j
                mod_tokens.clear()
                continue
            mod_tokens.clear()
            i = m_w.end()
            while i < n:
                if text[i] == "(":
                    i = _skip_balanced_delim(text, i, "(", ")")
                elif text[i] == "[":
                    i = _skip_balanced_delim(text, i, "[", "]")
                elif text[i] == ";":
                    i += 1
                    break
                elif text[i] == "{":
                    i = _skip_balanced_delim(text, i, "{", "}")
                    break
                else:
                    i += 1
            continue
        mod_tokens.clear()
        i += 1
    return fns, types, impls


def _parse_verus_scope(
    text: str,
) -> tuple[dict[str, list[tuple[str, str, bool]]], set[str], list[tuple[str, str]]]:
    """Parse top-level declarations inside a Verus scope (verus! block or impl body)."""
    fns_full, types, impls = _parse_verus_scope_with_bodies(text)
    fns = {
        k: [(kind, hdr, has_body) for kind, hdr, has_body, _body in v]
        for k, v in fns_full.items()
    }
    return fns, types, impls


def _extract_proof_block_lemma_calls(vtext: str) -> set[str]:
    """Return set of `lemma_*` names called inside brace-balanced `proof { ... }` blocks."""
    called: set[str] = set()
    for m in re.finditer(r"\bproof\s*\{", vtext):
        if _is_kw_blocked(vtext, m.start()):
            continue
        brace_pos = m.end() - 1
        end_pos = _skip_balanced_delim(vtext, brace_pos, "{", "}")
        proof_body = vtext[brace_pos + 1 : end_pos - 1]
        for lm in re.finditer(r"\b(lemma_[A-Za-z0-9_]+)\s*\(", proof_body):
            if _is_raw_ident_at(proof_body, lm.start(1)):
                continue
            k = lm.start(1) - 1
            while k >= 0 and proof_body[k].isspace():
                k -= 1
            if k >= 0 and proof_body[k] == ".":
                continue
            called.add(lm.group(1))
    return called


def _has_proof_block_with_lemma_call(vtext: str) -> bool:
    """Return True iff vtext contains a brace-balanced `proof { ... lemma_*(...) ... }` block."""
    return bool(_extract_proof_block_lemma_calls(vtext))


def _impl_matches_type(impl_hdr: str, type_name: str) -> bool:
    """Return True iff `impl_hdr` is an inherent `impl ... <type_name>` block."""
    return bool(
        re.match(
            rf"^impl(?:\s*<[^>]*>)?\s+{re.escape(type_name)}(?:\s*<[^>]*>)?(?:\s+where\b.*)?$",
            impl_hdr,
        )
    )


def _extract_verus_blocks(src: str) -> str:
    """Extract top-level (brace/paren/bracket-depth-0) live `verus! { ... }` block bodies."""
    masked = _strip_dead_cfg_and_macros(_strip_rust_comments(src, mask_literals=True))
    blocks: list[str] = []
    n = len(masked)
    i = 0
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    in_verus = False
    buf: list[str] = []

    while i < n:
        if not in_verus:
            if (
                brace_depth == 0
                and paren_depth == 0
                and bracket_depth == 0
                and masked[i] == "v"
                and (i == 0 or not _is_ident_char(masked[i - 1]))
                and not _is_kw_blocked(masked, i)
            ):
                m_verus = _VERUS_MACRO_RE.match(masked, i)
                if m_verus:
                    j = m_verus.end()
                    while j < n and masked[j].isspace():
                        j += 1
                    if j < n and masked[j] == "{":
                        in_verus = True
                        brace_depth = 1
                        buf = []
                        i = j + 1
                        continue
            ch = masked[i]
            if ch == "{":
                brace_depth += 1
            elif ch == "}":
                brace_depth = max(0, brace_depth - 1)
            elif ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth = max(0, paren_depth - 1)
            elif ch == "[":
                bracket_depth += 1
            elif ch == "]":
                bracket_depth = max(0, bracket_depth - 1)
            i += 1
            continue

        ch = masked[i]
        if ch == "{":
            brace_depth += 1
            buf.append(ch)
        elif ch == "}":
            brace_depth -= 1
            if brace_depth == 0:
                blocks.append("".join(buf))
                buf = []
                in_verus = False
            else:
                buf.append(ch)
        else:
            buf.append(ch)
        i += 1

    if in_verus and buf:
        blocks.append("".join(buf))
    return "\n".join(blocks)


_MOD_DECL_RE = re.compile(r"\bmod\s+((?:r#)?[A-Za-z_][A-Za-z0-9_]*)\b")
_USE_KW_RE = re.compile(r"use\b")
_SHADOW_MACRO_RULES_RE = re.compile(r"macro_rules\s*!\s*(?:r#)?(verus)\b")
_SHADOW_MACRO_METAVAR_RE = re.compile(r"macro_rules\s*!\s*\$")
_SHADOW_MACRO2_RE = re.compile(r"\bmacro\s+(?:r#)?(verus)\b")
_SHADOW_ITEM_RE = re.compile(
    r"\b(?:fn|struct|enum|mod|type|const|static|trait|union)\s+(?:r#)?(verus|vstd)\b"
)
_SHADOW_EXTERN_CRATE_RE = re.compile(
    r"\bextern\s+crate\s+(?:(?:r#)?verus\b|[^;]*\bas\s+(?:r#)?(verus|vstd)\b)"
)


def _strip_raw_ident(ident: str) -> str:
    s = ident.strip()
    return s[2:] if s.startswith("r#") else s


def _parse_use_tree(
    tree: str, prefix: tuple[str, ...] = ()
) -> list[tuple[tuple[str, ...], str]]:
    """Expand a masked Rust `use` tree into `(normalized_path_segments, normalized_bound_name)` pairs."""
    s = tree.strip()
    if not s:
        return []
    parts = _split_top_level_commas(s)
    if len(parts) > 1:
        out: list[tuple[tuple[str, ...], str]] = []
        for part in parts:
            out.extend(_parse_use_tree(part, prefix))
        return out

    brace_idx = s.find("{")
    if brace_idx != -1:
        end_b = _skip_balanced_delim(s, brace_idx, "{", "}")
        head = s[:brace_idx].strip()
        inner = s[brace_idx + 1 : end_b - 1]
        head_segs = tuple(
            _strip_raw_ident(seg) for seg in head.split("::") if seg.strip()
        )
        return _parse_use_tree(inner, prefix + head_segs)

    m_as = next(
        (m for m in re.finditer(r"\bas\b", s) if not _is_kw_blocked(s, m.start())),
        None,
    )
    if m_as is not None:
        path_part = s[: m_as.start()].strip()
        alias_part = s[m_as.end() :].strip()
        segs = prefix + tuple(
            _strip_raw_ident(seg) for seg in path_part.split("::") if seg.strip()
        )
        return [(segs, _strip_raw_ident(alias_part))] if alias_part else []

    segs = prefix + tuple(
        _strip_raw_ident(seg) for seg in s.split("::") if seg.strip()
    )
    if not segs:
        return []
    if segs[-1] == "self":
        bound = segs[-2] if len(segs) >= 2 else "self"
    else:
        bound = segs[-1]
    return [(segs, bound)]


def _iter_use_statements(
    masked: str, *, only_top_level_outside_verus: bool = False
) -> list[tuple[int, int, str, int]]:
    """Return `(lineno, brace_depth, use_body, start_offset)` for Rust `use` statements in masked source."""
    n = len(masked)
    i = 0
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    in_verus = False
    out: list[tuple[int, int, str, int]] = []

    while i < n:
        if only_top_level_outside_verus and not in_verus:
            if (
                brace_depth == 0
                and paren_depth == 0
                and bracket_depth == 0
                and masked[i] == "v"
                and (i == 0 or not _is_ident_char(masked[i - 1]))
                and not _is_kw_blocked(masked, i)
            ):
                m_verus = _VERUS_MACRO_RE.match(masked, i)
                if m_verus:
                    j = m_verus.end()
                    while j < n and masked[j].isspace():
                        j += 1
                    if j < n and masked[j] == "{":
                        in_verus = True
                        brace_depth = 1
                        i = j + 1
                        continue

        ch = masked[i]
        if not in_verus:
            if (
                ch == "u"
                and (i == 0 or not _is_ident_char(masked[i - 1]))
                and not _is_kw_blocked(masked, i)
            ):
                m_use = _USE_KW_RE.match(masked, i)
                if m_use:
                    j = m_use.end()
                    while j < n and masked[j].isspace():
                        j += 1
                    if j < n and masked[j] != "<" and (
                        masked[m_use.end()].isspace() or masked[j] in (":", "{", "*")
                    ):
                        local_brace = 0
                        k = j
                        while k < n:
                            c2 = masked[k]
                            if c2 == "{":
                                local_brace += 1
                            elif c2 == "}":
                                if local_brace == 0:
                                    break
                                local_brace -= 1
                            elif c2 == ";" and local_brace == 0:
                                break
                            k += 1
                        if k < n and masked[k] == ";" and local_brace == 0:
                            if not only_top_level_outside_verus or (
                                brace_depth == 0 and paren_depth == 0 and bracket_depth == 0
                            ):
                                lineno = masked.count("\n", 0, i) + 1
                                out.append((lineno, brace_depth, masked[j:k], i))
                            i = k + 1
                            continue

        if ch == "{":
            brace_depth += 1
        elif ch == "}":
            brace_depth = max(0, brace_depth - 1)
            if in_verus and brace_depth == 0:
                in_verus = False
        elif not in_verus:
            if ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth = max(0, paren_depth - 1)
            elif ch == "[":
                bracket_depth += 1
            elif ch == "]":
                bracket_depth = max(0, bracket_depth - 1)
        i += 1
    return out


def _find_first_top_level_verus_offset(live: str) -> int | None:
    """Return byte offset of the first top-level `verus! {` in dead-cfg-stripped source, or None."""
    n = len(live)
    i = 0
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    while i < n:
        if (
            brace_depth == 0
            and paren_depth == 0
            and bracket_depth == 0
            and live[i] == "v"
            and (i == 0 or not _is_ident_char(live[i - 1]))
            and not _is_kw_blocked(live, i)
        ):
            m_verus = _VERUS_MACRO_RE.match(live, i)
            if m_verus:
                j = m_verus.end()
                while j < n and live[j].isspace():
                    j += 1
                if j < n and live[j] == "{":
                    return i
        ch = live[i]
        if ch == "{":
            brace_depth += 1
        elif ch == "}":
            brace_depth = max(0, brace_depth - 1)
        elif ch == "(":
            paren_depth += 1
        elif ch == ")":
            paren_depth = max(0, paren_depth - 1)
        elif ch == "[":
            bracket_depth += 1
        elif ch == "]":
            bracket_depth = max(0, bracket_depth - 1)
        i += 1
    return None


def _has_live_vstd_prelude_import(raw: str) -> bool:
    """Verify module explicitly imports `vstd::prelude::*` or `vstd::prelude::verus` at top-level outside `verus!`."""
    masked = _strip_rust_comments(raw, mask_literals=True)
    live = _strip_dead_cfg_and_macros(masked)
    first_verus = _find_first_top_level_verus_offset(live)
    if first_verus is None:
        return False
    for _lineno, _depth, use_body, use_off in _iter_use_statements(
        live, only_top_level_outside_verus=True
    ):
        if use_off > first_verus:
            continue
        for segs, bound in _parse_use_tree(use_body):
            if segs == ("vstd", "prelude", "*"):
                return True
            if segs == ("vstd", "prelude", "verus") and bound == "verus":
                return True
    return False


def _check_verus_macro_shadowing(src_dir: Path, required_modules: set[str]) -> list[str]:
    """Pre-strip & post-strip scan across `crates/lamina_core/src/*.rs` rejecting `verus!` macro shadowing."""
    hits: list[str] = []
    rs_files = sorted(src_dir.rglob("*.rs"))
    masked_by_path: dict[Path, str] = {}
    local_mod_names: set[str] = {p.stem for p in rs_files if p.stem != "lib"}

    for rs_path in rs_files:
        raw = rs_path.read_text(encoding="utf-8")
        masked = _strip_rust_comments(raw, mask_literals=True)
        masked_by_path[rs_path] = masked
        for m_mod in _MOD_DECL_RE.finditer(masked):
            if not _is_kw_blocked(masked, m_mod.start()):
                local_mod_names.add(_strip_raw_ident(m_mod.group(1)))

    for rs_path in rs_files:
        masked = masked_by_path[rs_path]
        rel_name = rs_path.relative_to(src_dir).as_posix()

        # 1. Pre-strip macro_rules! verus / macro_rules! $ / macro verus / item definitions shadowing verus or vstd
        for pat, label in (
            (_SHADOW_MACRO_RULES_RE, "forbidden macro_rules! shadowing verus!"),
            (_SHADOW_MACRO_METAVAR_RE, "forbidden metavariable-named macro_rules!"),
            (_SHADOW_MACRO2_RE, "forbidden macro shadowing verus!"),
            (_SHADOW_ITEM_RE, "forbidden item definition shadowing verus/vstd"),
            (_SHADOW_EXTERN_CRATE_RE, "forbidden extern crate shadowing verus/vstd"),
        ):
            for m in pat.finditer(masked):
                if _is_kw_blocked(masked, m.start()):
                    continue
                lineno = masked.count("\n", 0, m.start()) + 1
                hits.append(f"{rel_name}:{lineno}: {label}: {m.group(0)}")

        # 2. Pre-strip #[macro_use] / #![macro_use] anywhere in lamina_core/src
        i = 0
        n = len(masked)
        while i < n:
            if masked[i] == "#":
                j = i + 1
                while j < n and masked[j].isspace():
                    j += 1
                if j < n and masked[j] == "!":
                    j += 1
                    while j < n and masked[j].isspace():
                        j += 1
                if j < n and masked[j] == "[":
                    attr_end = _skip_balanced_delim(masked, j, "[", "]")
                    attr_body = masked[j + 1 : attr_end - 1]
                    if re.search(r"\b(?:r#)?macro_use\b", attr_body):
                        lineno = masked.count("\n", 0, i) + 1
                        hits.append(f"{rel_name}:{lineno}: forbidden #[macro_use] attribute")
                    i = attr_end
                    continue
            i += 1

        # 3. Pre-strip `use` tree scan: reject any `use` binding `verus` (except exact `vstd::prelude::verus`),
        #    any binding of `vstd`, or any local/internal glob `use` (except `super::*` inside inner test mods).
        for lineno, brace_depth, use_body, _off in _iter_use_statements(masked):
            for segs, bound in _parse_use_tree(use_body):
                if bound == "verus" and segs != ("vstd", "prelude", "verus"):
                    hits.append(
                        f"{rel_name}:{lineno}: forbidden use binding 'verus' from {'::'.join(segs)}"
                    )
                elif bound == "vstd":
                    hits.append(
                        f"{rel_name}:{lineno}: forbidden use binding 'vstd' from {'::'.join(segs)}"
                    )
                elif segs and segs[-1] == "*":
                    if segs == ("vstd", "prelude", "*"):
                        continue
                    if segs == ("super", "*") and brace_depth > 0:
                        continue
                    if segs[0] in ("crate", "self", "super") or segs[0] in local_mod_names:
                        hits.append(
                            f"{rel_name}:{lineno}: forbidden local/internal glob use {'::'.join(segs)}"
                        )

    # 4. Require explicit live `use vstd::prelude::*;` or `use vstd::prelude::verus;` on every audited module
    for mod_name in sorted(required_modules):
        mod_path = src_dir / mod_name
        if not mod_path.is_file():
            continue
        raw = mod_path.read_text(encoding="utf-8")
        if not _has_live_vstd_prelude_import(raw):
            hits.append(
                f"{mod_name}: missing top-level live `use vstd::prelude::*;` (or `use vstd::prelude::verus;`) before `verus!`"
            )

    return hits


_FORBIDDEN_INCLUDE_MACRO_RE = re.compile(
    r"\b(?:r#)?(include|include_str|include_bytes)\s*!"
)


def _attr_contains_path(attr_body: str) -> bool:
    """Return True iff `attr_body` is `path = ...` or `cfg_attr(..., path = ...)` (recursively)."""
    s = attr_body.strip().lstrip(":").strip()
    if re.match(r"^(?:r#)?path\s*=", s):
        return True
    unwrapped = _unwrap_attr_call(s)
    if unwrapped is not None:
        segs, inner = unwrapped
        if segs and segs[-1] == "cfg_attr":
            parts = _split_top_level_commas(inner)
            return any(_attr_contains_path(part) for part in parts[1:])
    return False


def _attr_has_cfg_or_path(attr_body: str) -> bool:
    """Return True iff `attr_body` is `cfg(...)`, `cfg_attr(...)`, or `path = ...`."""
    unwrapped = _unwrap_attr_call(attr_body)
    if unwrapped is not None:
        segs, _inner = unwrapped
        if segs and segs[-1] in ("cfg", "cfg_attr"):
            return True
    return _attr_contains_path(attr_body)


def _scan_lib_rs_mod_decls(
    text: str,
) -> tuple[
    dict[str, list[tuple[int, list[str]]]],
    list[tuple[str, int]],
    list[tuple[int, str]],
]:
    """Scan masked `lib.rs` for top-level external `mod <stem>;`, inline `mod <stem> {`, and crate `#![cfg*/path]`."""
    n = len(text)
    i = 0
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    pending_attrs: list[str] = []
    in_pub_vis = False
    top_external: dict[str, list[tuple[int, list[str]]]] = {}
    inline_mods: list[tuple[str, int]] = []
    inner_bad_attrs: list[tuple[int, str]] = []

    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue

        at_top = brace_depth == 0 and paren_depth == 0 and bracket_depth == 0

        if ch == "#":
            j = i + 1
            while j < n and text[j].isspace():
                j += 1
            is_inner = False
            if j < n and text[j] == "!":
                is_inner = True
                j += 1
                while j < n and text[j].isspace():
                    j += 1
            if j < n and text[j] == "[":
                attr_end = _skip_balanced_delim(text, j, "[", "]")
                attr_body = text[j + 1 : attr_end - 1]
                if is_inner:
                    if at_top and _attr_has_cfg_or_path(attr_body):
                        lineno = text.count("\n", 0, i) + 1
                        inner_bad_attrs.append((lineno, attr_body.strip()))
                elif at_top:
                    pending_attrs.append(attr_body.strip())
                i = attr_end
                continue

        if ch == "{":
            brace_depth += 1
            pending_attrs.clear()
            in_pub_vis = False
            i += 1
            continue
        if ch == "}":
            brace_depth = max(0, brace_depth - 1)
            if brace_depth == 0 and paren_depth == 0 and bracket_depth == 0:
                pending_attrs.clear()
                in_pub_vis = False
            i += 1
            continue
        if ch == "(":
            if at_top and in_pub_vis:
                end_p = _skip_balanced_delim(text, i, "(", ")")
                in_pub_vis = False
                i = end_p
                continue
            paren_depth += 1
            if at_top:
                pending_attrs.clear()
            i += 1
            continue
        if ch == ")":
            paren_depth = max(0, paren_depth - 1)
            i += 1
            continue
        if ch == "[":
            bracket_depth += 1
            if at_top:
                pending_attrs.clear()
                in_pub_vis = False
            i += 1
            continue
        if ch == "]":
            bracket_depth = max(0, bracket_depth - 1)
            i += 1
            continue
        if ch == ";":
            if at_top:
                pending_attrs.clear()
                in_pub_vis = False
            i += 1
            continue

        if ch.isalpha() or ch == "_":
            m_w = _WORD_RE.match(text, i)
            w = m_w.group(0)
            blocked = _is_kw_blocked(text, i)
            if not blocked and w == "pub" and at_top:
                in_pub_vis = True
                i = m_w.end()
                continue
            if not blocked and w == "mod":
                j = m_w.end()
                while j < n and text[j].isspace():
                    j += 1
                m_name = _MACRO_NAME_RE.match(text, j)
                if m_name:
                    stem = _strip_raw_ident(m_name.group(0))
                    k = m_name.end()
                    while k < n and text[k].isspace():
                        k += 1
                    lineno = text.count("\n", 0, i) + 1
                    if k < n and text[k] == "{":
                        inline_mods.append((stem, lineno))
                        pending_attrs.clear()
                        in_pub_vis = False
                        i = k
                        continue
                    if k < n and text[k] == ";":
                        if at_top:
                            top_external.setdefault(stem, []).append(
                                (lineno, list(pending_attrs))
                            )
                        pending_attrs.clear()
                        in_pub_vis = False
                        i = k + 1
                        continue
            if at_top:
                pending_attrs.clear()
                in_pub_vis = False
            i = m_w.end()
            continue

        if at_top:
            pending_attrs.clear()
            in_pub_vis = False
        i += 1

    return top_external, inline_mods, inner_bad_attrs


def _check_lib_module_declarations(src_dir: Path, required_modules: set[str]) -> list[str]:
    """Validate `lib.rs` unconditionally declares every audited module and crate lacks `#[path]`/`include!`."""
    hits: list[str] = []
    required_stems = sorted(Path(m).stem for m in required_modules)
    required_stem_set = set(required_stems)

    lib_path = src_dir / "lib.rs"
    if not lib_path.is_file():
        return ["lib.rs: missing crate root lib.rs"]

    lib_raw = lib_path.read_text(encoding="utf-8")
    lib_masked = _strip_rust_comments(lib_raw, mask_literals=True)
    lib_live = _strip_dead_cfg_and_macros(lib_masked)

    for stage, text in (("pre-strip", lib_masked), ("post-strip", lib_live)):
        top_ext, inline_mods, inner_bad = _scan_lib_rs_mod_decls(text)
        for lineno, attr_body in inner_bad:
            hits.append(
                f"lib.rs:{lineno}: forbidden crate-level #![{attr_body}] attribute ({stage})"
            )
        for stem, lineno in inline_mods:
            if stem in required_stem_set:
                hits.append(
                    f"lib.rs:{lineno}: forbidden inline `mod {stem} {{ ... }}` declaration ({stage})"
                )
        for stem in required_stems:
            decls = top_ext.get(stem, [])
            if len(decls) != 1:
                hits.append(
                    f"lib.rs: expected exactly 1 unconditional top-level `mod {stem};` declaration, found {len(decls)} ({stage})"
                )
            for lineno, attrs in decls:
                for attr_body in attrs:
                    if _attr_has_cfg_or_path(attr_body):
                        hits.append(
                            f"lib.rs:{lineno}: forbidden attribute #[{attr_body}] on audited module '{stem}' ({stage})"
                        )

    for rs_path in sorted(src_dir.rglob("*.rs")):
        raw = rs_path.read_text(encoding="utf-8")
        masked = _strip_rust_comments(raw, mask_literals=True)
        rel_name = rs_path.relative_to(src_dir).as_posix()

        i = 0
        n = len(masked)
        while i < n:
            if masked[i] == "#":
                j = i + 1
                while j < n and masked[j].isspace():
                    j += 1
                if j < n and masked[j] == "!":
                    j += 1
                    while j < n and masked[j].isspace():
                        j += 1
                if j < n and masked[j] == "[":
                    attr_end = _skip_balanced_delim(masked, j, "[", "]")
                    attr_body = masked[j + 1 : attr_end - 1]
                    if _attr_contains_path(attr_body):
                        lineno = masked.count("\n", 0, i) + 1
                        hits.append(
                            f"{rel_name}:{lineno}: forbidden #[path] / cfg_attr(..., path = ...) attribute"
                        )
                    i = attr_end
                    continue
            i += 1

        for m_inc in _FORBIDDEN_INCLUDE_MACRO_RE.finditer(masked):
            lineno = masked.count("\n", 0, m_inc.start()) + 1
            hits.append(
                f"{rel_name}:{lineno}: forbidden {m_inc.group(1)}! macro invocation"
            )

    return hits


_FORBIDDEN_VERIFIER_ATTR_ITEMS = frozenset(
    {
        "external",
        "external_body",
        "external_fn_specification",
        "external_type_specification",
        "external_trait_specification",
        "external_trait_extension",
        "assume_specification",
        "exec_allows_no_decreases_clause",
        "admit",
        "assume",
    }
)
_FORBIDDEN_EXTERNAL_STANDALONE_ATTRS = frozenset(
    {
        "external_body",
        "external_fn_specification",
        "external_type_specification",
        "external_trait_specification",
        "external_trait_extension",
        "assume_specification",
        "exec_allows_no_decreases_clause",
    }
)
_VERUS_ATTR_CONTAINERS = frozenset({"verifier", "verus_builtin", "verus_verify"})
_FORBIDDEN_VERUS_USE_SYMS = _FORBIDDEN_VERIFIER_ATTR_ITEMS | frozenset(
    {"verifier", "verus_builtin", "verus_verify", "verus_builtin_macros"}
)
_FORBIDDEN_VERIFIER_INNER_RE = re.compile(
    r"\b(?:r#)?(?:"
    + "|".join(sorted(_FORBIDDEN_VERIFIER_ATTR_ITEMS))
    + r")\b"
)

_PAREN_ARGS_PREFIX = r"\((?:[^()]|\((?:[^()]|\([^()]*\))*\))*"
_BRACK_ARGS_PREFIX = r"\[(?:[^\[\]]|\[(?:[^\[\]]|\[[^\[\]]*\])*\])*"
_BRACE_ARGS_PREFIX = r"\{(?:[^{}]|\{(?:[^{}]|\{[^{}]*\})*\})*"
_VERUS_LIST_PREFIX = (
    r"(?:"
    + _PAREN_ARGS_PREFIX
    + r"|"
    + _BRACK_ARGS_PREFIX
    + r"|"
    + _BRACE_ARGS_PREFIX
    + r")"
)

_EXTERNAL_POLICY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("forbidden external_body", re.compile(r"\b(?:r#)?external_body\b")),
    (
        "forbidden verifier external",
        re.compile(
            r"\b(?:r#)?(?:verifier|verus_builtin|verus_verify)\s*"
            r"(?:::\s*(?:r#)?external\b"
            r"|"
            + _VERUS_LIST_PREFIX
            + r"\b(?:r#)?external\b)"
        ),
    ),
    (
        "forbidden external specification/extension",
        re.compile(
            r"\b(?:r#)?external_(?:fn|type|trait)_specification\b"
            r"|\b(?:r#)?external_trait_extension\b"
        ),
    ),
    (
        "forbidden assume_specification",
        re.compile(r"\b(?:r#)?assume_specification\b"),
    ),
    (
        "forbidden exec_allows_no_decreases_clause",
        re.compile(r"\b(?:r#)?exec_allows_no_decreases_clause\b"),
    ),
    (
        "forbidden admit/assume",
        re.compile(
            r"\b(?:r#)?(?:admit|assume)\s*(?:::\s*<(?:[^<>;{}]|<[^<>;{}]*>)*>\s*)?\("
            r"|\b(?:r#)?(?:verifier|verus_builtin|verus_verify)\s*"
            r"(?:::\s*(?:r#)?(?:admit|assume)\b"
            r"|"
            + _VERUS_LIST_PREFIX
            + r"\b(?:r#)?(?:admit|assume)\b)"
        ),
    ),
)


def _attr_forbidden_verus_tokens(attr_body: str) -> list[str]:
    """Return labels for any forbidden Verus external/admit/assume/decreases tokens inside `#[...]`."""
    s = attr_body.strip().lstrip(":").strip()
    if not s:
        return []

    unwrapped = _unwrap_attr_call(s)
    if unwrapped is not None:
        segs, inner = unwrapped
        if segs and segs[-1] == "cfg_attr":
            hits: list[str] = []
            for part in _split_top_level_commas(inner)[1:]:
                hits.extend(_attr_forbidden_verus_tokens(part))
            return hits
        if segs and segs[-1] in _VERUS_ATTR_CONTAINERS:
            hits = []
            for item in _split_top_level_commas(inner):
                m_tok = _FORBIDDEN_VERIFIER_INNER_RE.search(item)
                if m_tok:
                    tok = _strip_raw_ident(m_tok.group(0))
                    hits.append(f"forbidden {segs[-1]}({tok})")
            return hits
        if len(segs) >= 2 and segs[-2] in _VERUS_ATTR_CONTAINERS:
            if segs[-1] in _FORBIDDEN_VERIFIER_ATTR_ITEMS:
                return [f"forbidden {segs[-2]}::{segs[-1]}"]
        if segs and segs[-1] in _FORBIDDEN_EXTERNAL_STANDALONE_ATTRS:
            return [f"forbidden {segs[-1]}"]
        return []

    head = s.split("=", 1)[0].strip().lstrip(":").strip()
    segs = [_strip_raw_ident(seg) for seg in head.split("::") if seg.strip()]
    if len(segs) >= 2 and segs[-2] in _VERUS_ATTR_CONTAINERS:
        if segs[-1] in _FORBIDDEN_VERIFIER_ATTR_ITEMS:
            return [f"forbidden {segs[-2]}::{segs[-1]}"]
    if segs and segs[-1] in _FORBIDDEN_EXTERNAL_STANDALONE_ATTRS:
        return [f"forbidden {segs[-1]}"]
    return []


def _check_external_body_policy(rs_path: Path, raw: str) -> list[str]:
    """Enforce ORIGINAL_REQUEST.md:40 & verify-verus.sh --no-cheating: forbid external*, admit/assume, exec_allows_no_decreases_clause, and verifier/verus_builtin aliasing."""
    hits: list[str] = []
    masked = _strip_rust_comments(raw, mask_literals=True)
    masked_lines = masked.splitlines()

    def _add_hit(lineno: int, label: str, fallback: str) -> None:
        snippet = (
            masked_lines[lineno - 1].strip()
            if 0 < lineno <= len(masked_lines)
            else fallback
        )
        msg = f"{rs_path.name}:{lineno}: {label}: {snippet}"
        if msg not in hits:
            hits.append(msg)

    for label, pat in _EXTERNAL_POLICY_PATTERNS:
        for m in pat.finditer(masked):
            lineno = masked.count("\n", 0, m.start()) + 1
            _add_hit(lineno, label, m.group(0))

    # Balanced #[...] / #![...] attribute scan (handles arbitrarily nested verifier(...) / cfg_attr(...))
    i = 0
    n = len(masked)
    while i < n:
        if masked[i] == "#":
            j = i + 1
            while j < n and masked[j].isspace():
                j += 1
            if j < n and masked[j] == "!":
                j += 1
                while j < n and masked[j].isspace():
                    j += 1
            if j < n and masked[j] == "[":
                attr_end = _skip_balanced_delim(masked, j, "[", "]")
                attr_body = masked[j + 1 : attr_end - 1]
                lineno = masked.count("\n", 0, i) + 1
                for attr_label in _attr_forbidden_verus_tokens(attr_body):
                    _add_hit(lineno, attr_label, attr_body.strip())
                i = attr_end
                continue
        i += 1

    # Reject explicit `use` imports/aliases of verifier/verus_builtin/external/admit/assume
    for lineno, _depth, use_body, _off in _iter_use_statements(masked):
        for segs, bound in _parse_use_tree(use_body):
            bad_segs = [seg for seg in segs if seg in _FORBIDDEN_VERUS_USE_SYMS]
            if bad_segs or bound in _FORBIDDEN_VERUS_USE_SYMS:
                _add_hit(
                    lineno,
                    "forbidden verifier/external/admit/assume import",
                    f"use {use_body};",
                )

    return hits


def _assert_sql_error(
    ctx: VerusTestContext,
    sql: str,
    *,
    sess=None,
    expected_substr: str | None = None,
) -> str:
    """Execute SQL expecting a clean PostgreSQL ERROR without crashing."""
    if sess is not None:
        res = sess.execute(sql, check=False)
        if res.returncode == 0:
            raise AssertionError(f"Expected SQL ERROR, but succeeded:\n{sql}\nstdout={res.stdout}")
        err_text = res.stderr or res.stdout
    else:
        res = ctx.exec_sql(sql, check=False)
        if res.returncode == 0:
            raise AssertionError(f"Expected SQL ERROR, but succeeded:\n{sql}\nstdout={res.stdout}")
        err_text = res.stderr or res.stdout
    if expected_substr and expected_substr.lower() not in err_text.lower():
        raise AssertionError(
            f"Expected {expected_substr!r} in SQL error output, got:\n{err_text}"
        )
    return err_text


# ===========================================================================
# F1: Standalone lamina_core crate & Cargo workspace (6 tests)
# ===========================================================================


@test_case(
    id="t2_f1_forbidden_runtime_deps",
    tier=2,
    feature="F1",
    description="Reject PG/Arrow/compression/FS crates in lamina_core runtime dependency graph",
)
def t2_f1_forbidden_runtime_deps(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    meta_res = helpers.run_cargo_local(
        [
            "metadata",
            "--format-version",
            "1",
            "--locked",
            "--manifest-path",
            str(root / "crates" / "lamina_core" / "Cargo.toml"),
        ]
    )
    meta = json.loads(meta_res.stdout)
    pkgs = {pkg["id"]: pkg for pkg in meta["packages"]}
    lamina_id = next(
        pkg["id"] for pkg in meta["packages"] if pkg["name"] == "lamina_core"
    )
    nodes = {node["id"]: node for node in meta["resolve"]["nodes"]}
    lamina_node = nodes[lamina_id]

    for dep in lamina_node["deps"]:
        dep_pkg = pkgs[dep["pkg"]]
        dep_name = dep_pkg["name"]
        kinds = [dk.get("kind") for dk in dep.get("dep_kinds", [])]
        is_normal = any(k is None for k in kinds) or not kinds
        is_proc_macro = all(
            "proc-macro" in tgt.get("kind", []) for tgt in dep_pkg.get("targets", [])
        )
        if is_normal and not is_proc_macro:
            assert dep_name in {"vstd", "verus_builtin"}, (
                f"Unexpected normal runtime dependency in lamina_core: {dep_name!r}"
            )

    tree_res = helpers.run_cargo_local(
        [
            "tree",
            "-p",
            "lamina_core",
            "-e",
            "normal,no-proc-macro",
            "--prefix",
            "none",
            "--locked",
        ]
    )
    tree_names = {
        line.split()[0]
        for line in tree_res.stdout.splitlines()
        if line.strip()
    }
    bad = sorted(_FORBIDDEN_LAMINA_CORE_CRATES & tree_names)
    assert not bad, f"Forbidden crates found in lamina_core cargo tree: {bad}"

    for rs_path in sorted((root / "crates" / "lamina_core" / "src").rglob("*.rs")):
        code = _strip_rust_comments(rs_path.read_text(encoding="utf-8"))
        assert "std::fs" not in code, f"Forbidden std::fs in {rs_path}"
        assert "std::process" not in code, f"Forbidden std::process in {rs_path}"


@test_case(
    id="t2_f1_standalone_no_default_feat",
    tier=2,
    feature="F1",
    description="Build and test lamina_core standalone outside root workspace with --no-default-features",
)
def t2_f1_standalone_no_default_feat(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    tmp = ctx.make_tmp_dir("standalone_f1")
    copy_dir = tmp / "lamina_core"
    shutil.copytree(root / "crates" / "lamina_core", copy_dir)

    cargo_toml = copy_dir / "Cargo.toml"
    cargo_toml.write_text(
        "[workspace]\n\n" + cargo_toml.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    if (root / "Cargo.lock").is_file():
        shutil.copy2(root / "Cargo.lock", copy_dir / "Cargo.lock")

    target_dir = helpers.e2e_tmp_root() / "target"
    res = helpers.run_cargo_local(
        [
            "test",
            "--manifest-path",
            str(cargo_toml),
            "--no-default-features",
            "--lib",
            "--offline",
        ],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res.ok


@test_case(
    id="t2_f1_pinned_toolchain_compat",
    tier=2,
    feature="F1",
    description="Verify lamina_core compiles under pinned rustc 1.99.1 without post-MSRV APIs",
)
def t2_f1_pinned_toolchain_compat(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    tc_cfg = tomllib.loads((root / "rust-toolchain.toml").read_text(encoding="utf-8"))
    assert tc_cfg["toolchain"]["channel"] == "1.99.1", tc_cfg

    root_cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    core_cargo = tomllib.loads(
        (root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8")
    )
    assert root_cargo["package"]["rust-version"] == "1.99.1"
    assert core_cargo["package"]["rust-version"] == "1.99.1"

    target_dir = helpers.e2e_tmp_root() / "target"
    res = helpers.run_cargo_local(
        [
            "check",
            "--manifest-path",
            str(root / "crates" / "lamina_core" / "Cargo.toml"),
            "--lib",
        ],
        env={"RUSTUP_TOOLCHAIN": "1.99.1", "CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res.ok

    tc_list = subprocess.run(
        ["rustup", "toolchain", "list"],
        capture_output=True,
        text=True,
        check=False,
    )
    if tc_list.returncode == 0 and any(
        line.startswith("1.100.1") for line in tc_list.stdout.splitlines()
    ):
        res_100 = helpers.run_cargo_local(
            [
                "check",
                "--manifest-path",
                str(root / "crates" / "lamina_core" / "Cargo.toml"),
                "--lib",
            ],
            env={"RUSTUP_TOOLCHAIN": "1.100.1", "CARGO_TARGET_DIR": str(target_dir)},
        )
        assert res_100.ok


@test_case(
    id="t2_f1_pg_feature_metadata_matrix",
    tier=2,
    feature="F1",
    description="Validate pg17/pg18/pg19 Cargo feature definitions and metadata resolution",
)
def t2_f1_pg_feature_metadata_matrix(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    root_cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    feats = root_cargo["features"]
    assert feats["default"] == ["pg17"], feats
    assert feats["pg17"] == ["pgrx/pg17"], feats
    assert feats["pg18"] == ["pgrx/pg18"], feats
    assert feats["pg19"] == ["pgrx/pg19"], feats
    assert feats["pg_test"] == [], feats

    meta = json.loads(
        helpers.run_cargo_local(["metadata", "--no-deps", "--format-version", "1"]).stdout
    )
    lamina_pkg = next(p for p in meta["packages"] if p["name"] == "lamina_core")
    assert lamina_pkg["features"] == {}, lamina_pkg["features"]

    for feat in ("pg17", "pg18", "pg19"):
        res = helpers.run_cargo_local(
            [
                "metadata",
                "--format-version",
                "1",
                "--locked",
                "--no-default-features",
                "--features",
                feat,
            ]
        )
        assert res.ok, f"metadata failed for feature {feat}"


@test_case(
    id="t2_f1_root_pkg_version_preserved",
    tier=2,
    feature="F1",
    description="Verify pg_lamina 0.4.1 version consistency and CI release-version scripts",
)
def t2_f1_root_pkg_version_preserved(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    root_cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    core_cargo = tomllib.loads(
        (root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8")
    )
    control_text = (root / "pg_lamina.control").read_text(encoding="utf-8")

    assert root_cargo["package"]["name"] == "pg_lamina"
    assert root_cargo["package"]["version"] == "0.4.1"
    assert core_cargo["package"]["name"] == "lamina_core"
    assert core_cargo["package"]["version"] == "0.4.1"
    assert "default_version = '0.4.1'" in control_text

    p1 = subprocess.run(
        ["python3", "ci/test-release-version.py"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p1.returncode == 0, f"ci/test-release-version.py failed:\n{p1.stderr}"

    p2 = subprocess.run(
        ["python3", "ci/release-version.py", "v0.4.1"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert p2.returncode == 0 and p2.stdout.strip() == "0.4.1", (
        f"ci/release-version.py failed: rc={p2.returncode} out={p2.stdout!r} err={p2.stderr!r}"
    )


@test_case(
    id="t2_f1_workspace_public_api_smoke",
    tier=2,
    feature="F1",
    description="Verify external consumer crate accesses all required public lamina_core modules",
)
def t2_f1_workspace_public_api_smoke(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::{
    agg::{ColAggState, EmptyRun16},
    codec::{encode_varint_u32, pack_bitmap},
    filter_zm::{may_match_cmp, CmpOp, Selection},
    format::{ColType, MarkEntry},
    index::{ColumnZoneMaps, FixedZoneMap, KeyValue, PrimaryKeyIndex, StringZoneMap},
    tx_protocol::TxProtocolState,
    writer_core::BlockFraming,
};

#[test]
fn public_surface_smoke() {
    let _ = ColType::Utf8.default_pg_oid();
    let m = MarkEntry {
        block_offset: 0,
        compressed_len: 10,
        uncompressed_len: 20,
        offset_in_block: 0,
        granule_len: 20,
    };
    let mut buf = Vec::new();
    m.write_to(&mut buf);
    assert_eq!(MarkEntry::read_from(&buf).unwrap(), m);

    let framing = BlockFraming::new(64);
    assert!(!framing.has_pending());

    let szm = StringZoneMap::from_min_max_with_empty(0, false, Some(b"a"), Some(b"z"));
    let czm = ColumnZoneMaps::Utf8(vec![szm]);
    assert!(may_match_cmp(&czm, ColType::Utf8, 0, CmpOp::Eq, &KeyValue::Utf8("m".into()), 1));

    let fzm = FixedZoneMap {
        null_count: 0,
        min_raw: 1i64.to_le_bytes(),
        max_raw: 2i64.to_le_bytes(),
        sum_raw: 3i128.to_le_bytes(),
    };
    assert_eq!(fzm.min_i64(), 1);

    let pk = PrimaryKeyIndex {
        key_types: vec![ColType::I32],
        entries: vec![vec![KeyValue::I32(1)]],
    };
    assert_eq!(pk.range_for_prefix(&[KeyValue::I32(1)]), (0, 1));

    let st = ColAggState::new();
    assert_eq!(st.count, 0);
    let _ = EmptyRun16 { k0: 1, k1: 2, cnt: 3 };
    let _ = Selection::All;
    let tx = TxProtocolState::initial();
    assert_eq!(tx.next_part_id, 0);
    let mut bm = Vec::new();
    pack_bitmap(&[true, false], &mut bm);
    encode_varint_u32(128, &mut bm);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


# ===========================================================================
# F2: pg_lamina integration & zero runtime overhead (6 tests)
# ===========================================================================


@test_case(
    id="t2_f2_no_vstd_runtime_symbols",
    tier=2,
    feature="F2",
    description="Verify linked release artifact using lamina_core contains zero vstd/verus runtime symbols",
)
def t2_f2_no_vstd_runtime_symbols(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    lamina_core_dir = root / "crates" / "lamina_core"
    target_dir = helpers.e2e_tmp_root() / "target"

    probe_dir = ctx.make_tmp_dir("f2_nosym")
    crate_name = f"lamina_core_nosym_{uuid.uuid4().hex[:6]}"
    (probe_dir / "src").mkdir(parents=True, exist_ok=True)
    (probe_dir / "Cargo.toml").write_text(
        "\n".join(
            [
                "[workspace]",
                "",
                "[package]",
                f'name = "{crate_name}"',
                'version = "0.1.0"',
                'edition = "2021"',
                "",
                "[lib]",
                'crate-type = ["cdylib"]',
                "",
                "[dependencies]",
                f'lamina_core = {{ path = "{lamina_core_dir.as_posix()}" }}',
                "",
            ]
        ),
        encoding="utf-8",
    )
    (probe_dir / "src" / "lib.rs").write_text(
        r"""
use std::hint::black_box;
use lamina_core::agg::ColAggState;
use lamina_core::codec::{decode_utf8_varint_offsets, decode_varint_u32};
use lamina_core::format::{ColType, BLOOM_BYTES_PER_GRANULE};
use lamina_core::index::{
    trigram_bloom_insert, ColumnZoneMaps, KeyValue, PrimaryKeyIndex, StringZoneMap,
};
use lamina_core::tx_protocol::TxProtocolState;
use lamina_core::writer_core::BlockFraming;

#[no_mangle]
pub extern "C" fn lamina_e2e_probe_entry(ptr: *const u8, len: usize) -> usize {
    let slice = if ptr.is_null() || len == 0 {
        &[][..]
    } else {
        unsafe { std::slice::from_raw_parts(ptr, len) }
    };
    let mut acc = 0usize;
    if let Ok((v, used)) = decode_varint_u32(black_box(slice)) {
        acc ^= (v as usize) ^ used;
    }
    if let Ok((offs, start)) = decode_utf8_varint_offsets(black_box(slice), black_box(1)) {
        acc ^= offs.len() ^ start;
    }
    if let Ok(pk) = PrimaryKeyIndex::decode(black_box(slice)) {
        let (lo, hi) = pk.range_for_prefix(&[KeyValue::I32(1)]);
        acc ^= lo ^ hi;
    }
    let zm = StringZoneMap::from_min_max_with_empty(0, false, Some(slice), Some(slice));
    let czm = ColumnZoneMaps::Utf8(vec![zm]);
    if czm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("x".to_string()), 1) {
        acc ^= 1;
    }
    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];
    trigram_bloom_insert(&mut bf, black_box(slice));
    acc ^= bf[0] as usize;
    let framing = BlockFraming::new(black_box(64 * 1024));
    let st = ColAggState::new();
    let tx = TxProtocolState::initial();
    acc ^ (framing.has_pending() as usize) ^ (st.count as usize) ^ (tx.next_part_id as usize)
}
""",
        encoding="utf-8",
    )
    if (root / "Cargo.lock").is_file():
        shutil.copy2(root / "Cargo.lock", probe_dir / "Cargo.lock")

    helpers.run_cargo_local(
        [
            "build",
            "--release",
            "--manifest-path",
            str(probe_dir / "Cargo.toml"),
        ],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    release_dir = target_dir / "release"
    artifacts = [
        p
        for p in sorted(release_dir.glob(f"lib{crate_name}.*"))
        if p.suffix in {".dylib", ".so", ".dll"} and p.is_file()
    ]
    assert artifacts, f"No linked cdylib found for {crate_name} under {release_dir}"
    artifact = artifacts[0]

    nm_proc = subprocess.run(
        ["nm", "--defined-only", str(artifact)],
        capture_output=True,
        text=True,
        check=False,
    )
    if nm_proc.returncode != 0:
        nm_proc = subprocess.run(
            ["nm", "-g", str(artifact)],
            capture_output=True,
            text=True,
            check=False,
        )
    assert nm_proc.returncode == 0, (
        f"nm failed on {artifact} (rc={nm_proc.returncode}): {nm_proc.stderr}"
    )
    defined_lines: list[str] = []
    bad_lines: list[str] = []
    for line in nm_proc.stdout.splitlines():
        stripped = line.strip()
        if not stripped or stripped.endswith(":"):
            continue
        parts = stripped.split()
        if len(parts) < 2:
            continue
        if len(parts) == 2 and len(parts[0]) == 1:
            # 2-column undefined/weak-undefined symbol line (macOS/Linux `nm -g`): "U sym" / "w sym"
            sym_type, sym_name = parts[0], parts[1]
        elif len(parts) >= 3 and len(parts[1]) == 1:
            # 3-column defined symbol line: "<addr> <type> <name...>"
            sym_type = parts[1]
            sym_name = " ".join(parts[2:])
        else:
            sym_type = parts[-2]
            sym_name = parts[-1]
        if sym_type in {"U", "u", "w", "v"}:
            continue
        defined_lines.append(stripped)
        lower = sym_name.lower()
        if any(tok in lower for tok in ("vstd::", "verus_builtin::", "vstd", "verus_builtin", "admit", "assume")):
            bad_lines.append(stripped)

    defined_text = "\n".join(defined_lines)
    assert "lamina_e2e_probe_entry" in defined_text, (
        f"Expected exported lamina_e2e_probe_entry symbol in {artifact.name}:\n{defined_text[:1000]}"
    )
    assert "lamina_core" in defined_text, (
        f"Expected linked lamina_core symbols in {artifact.name}:\n{defined_text[:1000]}"
    )
    assert not bad_lines, (
        f"Unexpected Verus/vstd symbols in compiled {artifact.name}:\n"
        + "\n".join(bad_lines[:20])
    )


@test_case(
    id="t2_f2_pg17_release_and_lib_check",
    tier=2,
    feature="F2",
    description="Verify pg_lamina cargo check --lib and release build succeed with pg17",
)
def t2_f2_pg17_release_and_lib_check(ctx: VerusTestContext) -> None:
    target_dir = helpers.e2e_tmp_root() / "target"
    res_check = helpers.run_cargo_local(
        ["check", "--lib", "--locked", "--no-default-features", "--features", "pg17"],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_check.ok
    res_rel = helpers.run_cargo_local(
        ["build", "--release", "--locked", "--no-default-features", "--features", "pg17"],
        env={"CARGO_TARGET_DIR": str(target_dir)},
    )
    assert res_rel.ok


@test_case(
    id="t2_f2_invalid_sql_no_crash",
    tier=2,
    feature="F2",
    description="Reject syntax error, multi-statement, missing table, and unsupported SQL without backend crash",
)
def t2_f2_invalid_sql_no_crash(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_sql_err")
    lname = ctx.lamina_name("sql_err")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, val text);
        INSERT INTO {src} VALUES (1, 'ok'), (2, 'good');
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    with ctx.open_session(on_error_stop=False) as sess:
        for bad_sql in (
            "SELECT FROM",
            "SELECT 1; SELECT 2",
            "SELECT * FROM no_such_lamina_tbl_xyz",
            f"SELECT generate_series(1, 3) FROM {lname}",
        ):
            _assert_sql_error(
                ctx,
                f"SELECT q::text FROM lamina.query({sql_literal(bad_sql)}) AS q;",
                sess=sess,
            )
        alive = sess.execute("SELECT 1;", check=True)
        assert alive.stdout.strip() == "1"
        rows = oracle.query_lamina(sess, f"SELECT count(*) AS n FROM {lname}")
        assert rows == [{"n": 2}], rows


@test_case(
    id="t2_f2_tables_v2_meta_rejection",
    tier=2,
    feature="F2",
    description="Reject invalid format_version metadata and format_version=1 rows in v2 lookup",
)
def t2_f2_tables_v2_meta_rejection(ctx: VerusTestContext) -> None:
    bad_v3 = ctx.lamina_name("v3_bad")
    _assert_sql_error(
        ctx,
        f"INSERT INTO lamina.tables (name, source_name, format_version) VALUES ({sql_literal(bad_v3)}, 'src', 3);",
    )
    _assert_sql_error(
        ctx,
        f"INSERT INTO lamina.tables (name, source_name, format_version) VALUES ({sql_literal(bad_v3)}, 'src', 0);",
    )

    v1_name = ctx.lamina_name("v1_bad")
    ctx.exec_sql(
        f"INSERT INTO lamina.tables (name, source_name, format_version) VALUES ({sql_literal(v1_name)}, 'src_v1', 1);"
    )
    _assert_sql_error(
        ctx,
        f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {v1_name}')}) AS q;",
        expected_substr="not found",
    )
    _assert_sql_error(
        ctx,
        "SELECT q::text FROM lamina.query('SELECT * FROM nonexistent_v2_tbl_999') AS q;",
        expected_substr="not found",
    )


@test_case(
    id="t2_f2_profile_query_errors",
    tier=2,
    feature="F2",
    description="Verify lamina.profile_query rejects invalid/missing SQL cleanly and succeeds on valid v2 SQL",
)
def t2_f2_profile_query_errors(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_prof")
    lname = ctx.lamina_name("prof")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, x bigint);
        INSERT INTO {src} VALUES (1, 10), (2, 20), (3, 30);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    with ctx.open_session(on_error_stop=False) as sess:
        _assert_sql_error(
            ctx,
            "SELECT lamina.profile_query('SELECT * FROM missing_prof_tbl')::text;",
            sess=sess,
        )
        _assert_sql_error(
            ctx,
            "SELECT lamina.profile_query('INVALID SQL ???')::text;",
            sess=sess,
        )
        prof = oracle.profile_lamina(sess, f"SELECT count(*) AS n FROM {lname}")
        assert prof.get("engine") == "native_v2", prof
        assert prof.get("row_count") == 1, prof
        assert prof.get("rows") == [{"n": 3}], prof


@test_case(
    id="t2_f2_non_superuser_denied",
    tier=2,
    feature="F2",
    description="Verify non-superuser role is denied cleanly on lamina SQL entrypoints",
)
def t2_f2_non_superuser_denied(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_nsu")
    lname = ctx.lamina_name("nsu")
    role = ctx.register_role("nonsu")
    ctx.exec_sql(
        f"""
        CREATE ROLE "{role}" NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN;
        GRANT USAGE ON SCHEMA lamina TO "{role}";
        GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA lamina TO "{role}";
        CREATE TABLE {src} (id int);
        INSERT INTO {src} VALUES (1);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    with ctx.open_session(on_error_stop=False) as sess:
        sess.execute(f'SET ROLE "{role}";', check=True)
        _assert_sql_error(
            ctx,
            f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {lname}')}) AS q;",
            sess=sess,
            expected_substr="superuser",
        )
        _assert_sql_error(
            ctx,
            f"SELECT lamina.profile_query({sql_literal(f'SELECT count(*) FROM {lname}')})::text;",
            sess=sess,
            expected_substr="superuser",
        )
        sess.execute("RESET ROLE;", check=True)
        assert sess.execute("SELECT 1;", check=True).stdout.strip() == "1"


# ===========================================================================
# F3: Pinned Verus toolchain & CI verification job (6 tests)
# ===========================================================================


@test_case(
    id="t2_f3_no_admit_assume_external",
    tier=2,
    feature="F3",
    description="Audit crates/lamina_core/src for zero admit()/assume() and forbid external_body/external/assume_specification",
)
def t2_f3_no_admit_assume_external(ctx: VerusTestContext) -> None:
    root = helpers.repo_root() / "crates" / "lamina_core" / "src"
    bad_pat = re.compile(r"\b(?:r#)?(?:admit|assume)\s*(?:::\s*<[^>]*>\s*)?\(")
    hits: list[str] = []
    for rs_path in sorted(root.rglob("*.rs")):
        raw = rs_path.read_text(encoding="utf-8")
        masked = _strip_rust_comments(raw, mask_literals=True)
        masked_lines = masked.splitlines()
        for m in bad_pat.finditer(masked):
            lineno = masked.count("\n", 0, m.start()) + 1
            snippet = (
                masked_lines[lineno - 1].strip()
                if 0 < lineno <= len(masked_lines)
                else m.group(0)
            )
            hits.append(f"{rs_path.name}:{lineno}: {snippet}")
        hits.extend(_check_external_body_policy(rs_path, raw))
    assert not hits, "Forbidden admit/assume/external in lamina_core:\n" + "\n".join(hits)


@test_case(
    id="t2_f3_verify_verus_rejects_bad",
    tier=2,
    feature="F3",
    description="Negative Verus check: verify-verus.sh fails non-zero when a failing proof is injected",
)
def t2_f3_verify_verus_rejects_bad(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    tmp = ctx.make_tmp_dir("verus_bad")
    (tmp / "scripts").mkdir(parents=True, exist_ok=True)
    shutil.copy2(root / "scripts" / "verify-verus.sh", tmp / "scripts" / "verify-verus.sh")
    shutil.copytree(root / "crates" / "lamina_core", tmp / "crates" / "lamina_core")
    if (root / "Cargo.lock").is_file():
        shutil.copy2(root / "Cargo.lock", tmp / "Cargo.lock")

    fmt_rs = tmp / "crates" / "lamina_core" / "src" / "format.rs"
    orig = fmt_rs.read_text(encoding="utf-8")
    marker = "} // verus!"
    assert marker in orig
    injected = orig.replace(
        marker,
        "pub proof fn e2e_neg_bad_proof() ensures 1 == 2 {}\n" + marker,
        1,
    )
    fmt_rs.write_text(injected, encoding="utf-8")

    proc = subprocess.run(
        ["bash", str(tmp / "scripts" / "verify-verus.sh")],
        cwd=tmp,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert proc.returncode != 0, (
        "Expected verify-verus.sh to fail on injected failing proof!"
    )
    combined = proc.stdout + "\n" + proc.stderr
    assert "e2e_neg_bad_proof" in combined, combined
    assert any(
        tok in combined.lower()
        for tok in ("postcondition not satisfied", "error", "errors")
    ), combined


@test_case(
    id="t2_f3_verify_verus_rejects_cheat",
    tier=2,
    feature="F3",
    description="Negative anti-cheat check: verify-verus.sh fails on admit() and assume(false)",
)
def t2_f3_verify_verus_rejects_cheat(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    for idx, cheat_stmt in enumerate(("admit();", "assume(false);")):
        tmp = ctx.make_tmp_dir(f"verus_cheat_{idx}")
        (tmp / "scripts").mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / "scripts" / "verify-verus.sh", tmp / "scripts" / "verify-verus.sh")
        shutil.copytree(root / "crates" / "lamina_core", tmp / "crates" / "lamina_core")
        if (root / "Cargo.lock").is_file():
            shutil.copy2(root / "Cargo.lock", tmp / "Cargo.lock")

        fmt_rs = tmp / "crates" / "lamina_core" / "src" / "format.rs"
        orig = fmt_rs.read_text(encoding="utf-8")
        fmt_rs.write_text(
            orig.replace(
                "} // verus!",
                f"pub proof fn e2e_neg_cheat() {{ {cheat_stmt} }}\n}} // verus!",
                1,
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            ["bash", str(tmp / "scripts" / "verify-verus.sh")],
            cwd=tmp,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert proc.returncode != 0, f"verify-verus.sh accepted {cheat_stmt}!"
        assert "Forbidden admit()/assume()" in proc.stderr, proc.stderr


@test_case(
    id="t2_f3_ci_workflow_verus_gate",
    tier=2,
    feature="F3",
    description="Verify .github/workflows/ci.yml enforces Verus without continue-on-error and gates release",
)
def t2_f3_ci_workflow_verus_gate(ctx: VerusTestContext) -> None:
    ci_path = helpers.repo_root() / ".github" / "workflows" / "ci.yml"
    text = ci_path.read_text(encoding="utf-8")

    m_verus = re.search(
        r"(?ms)^  verus:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)",
        text,
    )
    assert m_verus is not None, "Missing jobs.verus in .github/workflows/ci.yml"
    verus_block = m_verus.group(1)
    assert "bash scripts/verify-verus.sh" in verus_block
    assert 'toolchain: "1.100.1"' in verus_block
    assert "~/.verus/0.2026.12.13.c2ee748" in verus_block
    assert "continue-on-error: true" not in verus_block

    m_rel = re.search(
        r"(?ms)^  release:\n(.*?)(?=^  [a-zA-Z0-9_-]+:\n|\Z)",
        text,
    )
    assert m_rel is not None, "Missing jobs.release in .github/workflows/ci.yml"
    rel_block = m_rel.group(1)
    m_needs = re.search(r"needs:\s*\[([^\]]+)\]", rel_block)
    assert m_needs is not None, rel_block
    needs_items = [x.strip() for x in m_needs.group(1).split(",")]
    assert "verus" in needs_items, f"release.needs missing verus: {needs_items}"


@test_case(
    id="t2_f3_toolchain_verus_pin_match",
    tier=2,
    feature="F3",
    description="Verify verify-verus.sh, ci.yml, and lamina_core/Cargo.toml agree on pinned versions",
)
def t2_f3_toolchain_verus_pin_match(ctx: VerusTestContext) -> None:
    root = helpers.repo_root()
    vscript = (root / "scripts" / "verify-verus.sh").read_text(encoding="utf-8")
    ci_yml = (root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    core_toml = tomllib.loads(
        (root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8")
    )

    assert 'VERUS_VERSION="0.2026.12.13.c2ee748"' in vscript
    assert 'REQUIRED_RUST="1.100.1"' in vscript
    assert "0.2026.12.13.c2ee748" in ci_yml
    assert "1.100.1" in ci_yml
    assert core_toml["dependencies"]["vstd"] == "=0.0.0-2026-12-13-1030"
    assert core_toml["package"]["metadata"]["verus"]["verify"] is True


def _check_r2_r3_r4_proof_coverage(src_dir: Path) -> None:
    """Validate zero verus! macro shadowing and full R2/R3/R4 proof/spec coverage across `src_dir`."""

    def _verus_text(filename: str) -> str:
        raw = (src_dir / filename).read_text(encoding="utf-8")
        return _extract_verus_blocks(raw)

    def _fn_entries_verified(
        entries: list[tuple[str, str, bool, str]],
        sym_name: str,
    ) -> bool:
        for kind, hdr, has_body, _body in entries:
            if not has_body:
                continue
            if sym_name.startswith("spec_"):
                if kind == "spec":
                    return True
            elif sym_name.startswith("lemma_"):
                if kind == "proof" and _is_nontrivial_ensures(_extract_ensures_body(hdr)):
                    return True
            else:
                if kind == "exec" and _is_nontrivial_ensures(_extract_ensures_body(hdr)):
                    return True
        return False

    def _defined_in_parsed(
        parsed: tuple[
            dict[str, list[tuple[str, str, bool, str]]],
            set[str],
            dict[str, dict[str, list[tuple[str, str, bool, str]]]],
        ],
        sym: str,
    ) -> bool:
        top_fns, types, impl_fns_by_type = parsed
        if "::" in sym:
            type_name, method_name = sym.split("::", 1)
            impl_fns = impl_fns_by_type.get(type_name)
            if not impl_fns:
                return False
            return _fn_entries_verified(impl_fns.get(method_name, []), method_name)
        if sym[0].isupper():
            return sym in types
        return _fn_entries_verified(top_fns.get(sym, []), sym)

    def _target_proof_lemma_calls(
        parsed: tuple[
            dict[str, list[tuple[str, str, bool, str]]],
            set[str],
            dict[str, dict[str, list[tuple[str, str, bool, str]]]],
        ],
        sym_groups: tuple[tuple[str, ...], ...],
    ) -> set[str]:
        top_fns, _types, impl_fns_by_type = parsed
        calls: set[str] = set()
        for alts in sym_groups:
            for sym in alts:
                if "::" in sym:
                    type_name, method_name = sym.split("::", 1)
                    entries = impl_fns_by_type.get(type_name, {}).get(method_name, [])
                elif sym[0].isupper():
                    entries = []
                else:
                    entries = top_fns.get(sym, [])
                for kind, hdr, has_body, body in entries:
                    if (
                        kind == "exec"
                        and has_body
                        and _is_nontrivial_ensures(_extract_ensures_body(hdr))
                    ):
                        calls |= _extract_proof_block_lemma_calls(body)
        return calls

    parsed_cache: dict[
        str,
        tuple[
            str,
            bool,
            set[str],
            tuple[
                dict[str, list[tuple[str, str, bool, str]]],
                set[str],
                dict[str, dict[str, list[tuple[str, str, bool, str]]]],
            ],
        ],
    ] = {}

    def _load_module(filename: str):
        if filename not in parsed_cache:
            vtext = _verus_text(filename)
            top_fns, types, impls = _parse_verus_scope_with_bodies(vtext)
            impl_fns_by_type: dict[str, dict[str, list[tuple[str, str, bool, str]]]] = {}
            for impl_hdr, impl_body in impls:
                m_ty = re.match(
                    r"^impl(?:\s*<[^>]*>)?\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s*<[^>]*>)?(?:\s+where\b.*)?$",
                    impl_hdr,
                )
                if not m_ty:
                    continue
                ty_name = m_ty.group(1)
                if not _impl_matches_type(impl_hdr, ty_name):
                    continue
                ifns, _, _ = _parse_verus_scope_with_bodies(impl_body)
                bucket = impl_fns_by_type.setdefault(ty_name, {})
                for fn_name, fn_entries in ifns.items():
                    bucket.setdefault(fn_name, []).extend(fn_entries)
            has_own_proof = any(
                kind == "proof" and has_body and _is_nontrivial_ensures(_extract_ensures_body(hdr))
                for fn_list in top_fns.values()
                for kind, hdr, has_body, _body in fn_list
            )
            proof_lemma_calls = _extract_proof_block_lemma_calls(vtext)
            parsed_cache[filename] = (
                vtext,
                has_own_proof,
                proof_lemma_calls,
                (top_fns, types, impl_fns_by_type),
            )
        return parsed_cache[filename]

    required_obligations: dict[str, tuple[tuple[str, tuple[tuple[str, ...], ...]], ...]] = {
        "R2.1 StringZoneMap pruning": (
            (
                "index.rs",
                (
                    ("StringZoneMap",),
                    ("StringZoneMap::from_min_max_with_empty",),
                    ("string_zm_may_match_eq_bytes",),
                    ("ColumnZoneMaps::may_match_eq_bits", "ColumnZoneMaps::may_match_eq"),
                    ("string_zm_may_match_range_bytes",),
                    ("ColumnZoneMaps::may_match_range_bits", "ColumnZoneMaps::may_match_range"),
                    ("lemma_prefix_trunc_le",),
                    ("lemma_prefix_carry_gt",),
                ),
            ),
            (
                "filter_zm.rs",
                (
                    ("string_zm_may_match_neq_bytes",),
                    ("may_match_neq_bits", "may_match_neq"),
                ),
            ),
        ),
        "R2.2 PrimaryKeyIndex::range_for_prefix & cmp_asc_nulls_last": (
            (
                "index.rs",
                (
                    ("PrimaryKeyIndexBits", "PrimaryKeyIndex"),
                    ("PrimaryKeyIndexBits::range_for_prefix",),
                    ("kv_bits_cmp_asc_nulls_last", "cmp_asc_nulls_last"),
                    ("lemma_kv_cmp_total_order",),
                    ("lemma_range_for_prefix_zero_false_negatives",),
                ),
            ),
        ),
        "R2.3 Trigram Bloom soundness": (
            (
                "index.rs",
                (
                    ("trigram_bloom_bits",),
                    ("trigram_bloom_insert",),
                    ("trigram_bloom_may_contain",),
                    ("lemma_trigram_bloom_substring_soundness",),
                ),
            ),
        ),
        "R2.4 Zone-map 0-data-read agg + F64 NaN": (
            (
                "agg.rs",
                (
                    ("accumulate_fixed_zone_map_int", "accumulate_fixed_zone_map"),
                    ("accumulate_fixed_zone_map_f64_bits",),
                    ("accumulate_fixed_zone_maps_int", "accumulate_fixed_zone_maps"),
                    ("accumulate_fixed_zone_maps_f64_bits",),
                    ("lemma_zm_int_matches_scan_multi",),
                    ("lemma_zm_f64_matches_scan_multi",),
                ),
            ),
            (
                "writer_core.rs",
                (
                    ("FixedF64ZmBuilder",),
                    ("encode_f64_bits_granule",),
                    ("lemma_seq_f64_invariants",),
                ),
            ),
            (
                "index.rs",
                (
                    ("FixedZoneMap",),
                    ("spec_fixed_zm_covers_f64",),
                ),
            ),
        ),
        "R3.1 Varint & UTF-8 offset decoding": (
            (
                "codec.rs",
                (
                    ("decode_varint_u32",),
                    ("lemma_varint_roundtrip",),
                    ("decode_utf8_varint_offsets",),
                    ("decode_utf8_legacy_offsets",),
                    ("validate_utf8_offsets_i32",),
                    ("validate_utf8_segments_i32",),
                ),
            ),
        ),
        "R3.2 BlockFraming / MarkEntry / bitmaps": (
            (
                "writer_core.rs",
                (("BlockFraming",),),
            ),
            (
                "format.rs",
                (
                    ("MarkEntry",),
                    ("spec_mark_entry_valid",),
                    ("lemma_mark_entry_roundtrip",),
                ),
            ),
            (
                "codec.rs",
                (
                    ("pack_bitmap",),
                    ("bit_is_set",),
                ),
            ),
        ),
        "R3.3 PrimaryKeyIndex::encode / decode": (
            (
                "index.rs",
                (
                    ("PrimaryKeyIndexBits", "PrimaryKeyIndex"),
                    ("PrimaryKeyIndexBits::try_encode",),
                    ("spec_encode_pk_bits",),
                    ("PrimaryKeyIndexBits::decode",),
                    ("lemma_pk_bits_encode_injective",),
                    ("lemma_pk_bits_encode_is_decodable",),
                ),
            ),
        ),
        "R4.1 ColAggState::merge algebra": (
            (
                "agg.rs",
                (
                    ("ColAggExactBits",),
                    ("SpecColAgg",),
                    ("ColAggExactBits::merge",),
                    ("merge_col_agg_fields",),
                    ("lemma_col_agg_merge_identity",),
                    ("lemma_col_agg_merge_comm",),
                    ("lemma_col_agg_merge_assoc",),
                ),
            ),
        ),
        "R4.2 RLE / fast scans & utf8_char_len": (
            (
                "codec.rs",
                (
                    ("scan_nonempty_varint",),
                    ("lemma_scan_nonempty_varint_matches_full_decode",),
                    ("lemma_valid_utf8_subrange_ascii_bounds",),
                    ("extract_url_host_bytes",),
                ),
            ),
            (
                "agg.rs",
                (
                    ("EmptyRun16",),
                    ("collapse_empty_runs16",),
                    ("utf8_char_len",),
                    ("lemma_non_cont_bytes_eq_decode_utf8_len",),
                ),
            ),
        ),
        "R4.3 tx_protocol state machine": (
            (
                "tx_protocol.rs",
                (
                    ("decide_reconcile_action",),
                    ("decide_orphan_action",),
                    ("TxProtocolState",),
                    ("lemma_step_preserves_inv",),
                    ("lemma_unlocked_read_counterexample",),
                ),
            ),
        ),
    }

    audited_modules = {
        mod_name
        for checks in required_obligations.values()
        for mod_name, _ in checks
    }
    shadow_hits = _check_verus_macro_shadowing(src_dir, audited_modules)
    assert not shadow_hits, (
        "Forbidden verus! macro shadowing or missing vstd::prelude import:\n"
        + "\n".join(shadow_hits)
    )
    lib_hits = _check_lib_module_declarations(src_dir, audited_modules)
    assert not lib_hits, (
        "Invalid lib.rs module declaration or forbidden #[path]/include! usage:\n"
        + "\n".join(lib_hits)
    )
    policy_hits: list[str] = []
    admit_assume_pat = re.compile(
        r"\b(?:r#)?(?:admit|assume)\s*(?:::\s*<(?:[^<>;{}]|<[^<>;{}]*>)*>\s*)?\("
    )
    for rs_path in sorted(src_dir.rglob("*.rs")):
        raw = rs_path.read_text(encoding="utf-8")
        masked = _strip_rust_comments(raw, mask_literals=True)
        masked_lines = masked.splitlines()
        for m in admit_assume_pat.finditer(masked):
            lineno = masked.count("\n", 0, m.start()) + 1
            snippet = (
                masked_lines[lineno - 1].strip()
                if 0 < lineno <= len(masked_lines)
                else m.group(0)
            )
            policy_hits.append(f"{rs_path.name}:{lineno}: forbidden admit/assume: {snippet}")
        policy_hits.extend(_check_external_body_policy(rs_path, raw))
    policy_hits = list(dict.fromkeys(policy_hits))
    assert not policy_hits, (
        "Forbidden admit/assume/external policy violation in lamina_core:\n"
        + "\n".join(policy_hits)
    )

    for checks in required_obligations.values():
        for mod_name, _ in checks:
            _load_module(mod_name)
    verified_proof_fns: set[str] = {
        fn_name
        for _, _, _, (top_fns, _, _) in parsed_cache.values()
        for fn_name, fn_list in top_fns.items()
        if any(
            kind == "proof" and has_body and _is_nontrivial_ensures(_extract_ensures_body(hdr))
            for kind, hdr, has_body, _body in fn_list
        )
    }

    missing: list[str] = []
    for label, checks in required_obligations.items():
        for mod_name, sym_groups in checks:
            vtext, has_own_proof, proof_lemma_calls, parsed = _load_module(mod_name)
            target_calls = _target_proof_lemma_calls(parsed, sym_groups)
            has_proof = has_own_proof or (
                bool(target_calls)
                and all(lname in verified_proof_fns for lname in target_calls)
                and all(lname in verified_proof_fns for lname in proof_lemma_calls)
            )
            if not vtext.strip() or not has_proof:
                missing.append(
                    f"{label} ({mod_name}): missing verus! proof fn or verified proof {{ lemma_*(...) }} block"
                )
                continue
            for alts in sym_groups:
                if not any(_defined_in_parsed(parsed, sym) for sym in alts):
                    missing.append(
                        f"{label} ({mod_name}): missing verified definition with non-trivial ensures {' or '.join(alts)!r}"
                    )

    assert not missing, "Incomplete formal verification coverage:\n" + "\n".join(missing)


@test_case(
    id="t2_f3_all_10_r2_r3_r4_proofs",
    tier=2,
    feature="F3",
    description="Verify all 10 R2/R3/R4 properties have non-empty Verus specs/proofs and verify cleanly",
)
def t2_f3_all_10_r2_r3_r4_proofs(ctx: VerusTestContext) -> None:
    src_dir = helpers.repo_root() / "crates" / "lamina_core" / "src"
    _check_r2_r3_r4_proof_coverage(src_dir)

    res = helpers.run_verify_verus(check=False)
    assert res.returncode == 0, (
        f"verify-verus.sh failed (rc={res.returncode}):\n{res.stdout}\n{res.stderr}"
    )
    assert "0 errors" in res.stdout, res.stdout
    m_verified = re.search(r"(\d+)\s+verified,\s*0\s+errors", res.stdout)
    assert m_verified is not None and int(m_verified.group(1)) > 0, (
        f"Expected >= 1 verified item with 0 errors in verify-verus.sh output:\n{res.stdout}"
    )


# ===========================================================================
# F4: Varint LEB128 & offset decoding + StringArray unsafe safety (6 tests)
# ===========================================================================


@test_case(
    id="t2_f4_truncated_empty_varint",
    tier=2,
    feature="F4",
    description="Reject empty/truncated varint streams and truncated UTF-8 payload slices",
)
def t2_f4_truncated_empty_varint(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{decode_utf8_varint_offsets, decode_varint_u32};

#[test]
fn truncated_and_empty_varint() {
    assert_eq!(decode_utf8_varint_offsets(&[], 0).unwrap(), (vec![0], 0));
    assert!(decode_varint_u32(&[]).is_err());
    assert!(decode_varint_u32(&[0x80]).is_err());
    assert!(decode_varint_u32(&[0x81, 0x80]).is_err());

    assert!(decode_utf8_varint_offsets(&[], 1).is_err());
    assert!(decode_utf8_varint_offsets(&[0x80], 1).is_err());
    assert!(decode_utf8_varint_offsets(&[0x81, 0x80], 1).is_err());
    // Varint declares len=5, only 2 bytes follow
    assert!(decode_utf8_varint_offsets(&[5, b'a', b'b'], 1).is_err());
    // rows > payload.len()
    assert!(decode_utf8_varint_offsets(&[0, 0], 3).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f4_overlong_overflow_varint",
    tier=2,
    feature="F4",
    description="Reject shift>=28 overflow varint, non-canonical trailing 0x00, >i32::MAX, and cumulative sum overflow",
)
def t2_f4_overlong_overflow_varint(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_varint_offsets, decode_utf8_varint_offsets_i32_into, decode_varint_u32,
};

#[test]
fn overlong_and_overflow_varint() {
    // 5th byte >= 0x10 overflows u32
    assert!(decode_varint_u32(&[0x80, 0x80, 0x80, 0x80, 0x10]).is_err());
    // 6-byte varint
    assert!(decode_varint_u32(&[0x80; 6]).is_err());
    // Non-canonical trailing 0x00
    assert!(decode_varint_u32(&[0x80, 0x00]).is_err());

    // 0x8000_0000 fits u32 but exceeds i32::MAX
    let over_i32 = [0x80, 0x80, 0x80, 0x80, 0x08];
    assert_eq!(decode_varint_u32(&over_i32).unwrap(), (0x8000_0000u32, 5));
    assert!(decode_utf8_varint_offsets(&over_i32, 1).is_err());

    // Cumulative 2-row sum overflows i32::MAX (i32::MAX + 1)
    let two_rows = [0xFF, 0xFF, 0xFF, 0xFF, 0x07, 0x01];
    assert!(decode_utf8_varint_offsets(&two_rows, 2).is_err());

    // Negative base & base overflow in *_i32_into
    let mut offs = vec![0];
    assert!(decode_utf8_varint_offsets_i32_into(&[0], 1, -1, &mut offs).is_err());
    assert!(decode_utf8_varint_offsets_i32_into(&[1, b'x'], 1, i32::MAX, &mut offs).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f4_legacy_offsets_corruption",
    tier=2,
    feature="F4",
    description="Reject non-zero offsets[0], non-monotonic offsets, >i32::MAX, and truncated legacy payloads",
)
def t2_f4_legacy_offsets_corruption(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_legacy_offsets, decode_utf8_legacy_offsets_i32_into, validate_utf8_offsets_i32,
    validate_utf8_segments_i32,
};

#[test]
fn legacy_offsets_corruption() {
    // 1. Non-zero initial offset [1, 2]
    let mut bad_init = Vec::new();
    bad_init.extend_from_slice(&1u32.to_le_bytes());
    bad_init.extend_from_slice(&2u32.to_le_bytes());
    bad_init.extend_from_slice(b"ab");
    assert!(decode_utf8_legacy_offsets(&bad_init, 1).is_err());

    // 2. Non-monotonic [0, 10, 5] + 10 bytes
    let mut non_mono = Vec::new();
    for v in [0u32, 10, 5] {
        non_mono.extend_from_slice(&v.to_le_bytes());
    }
    non_mono.extend_from_slice(&[b'x'; 10]);
    assert!(decode_utf8_legacy_offsets(&non_mono, 2).is_err());

    // 3. Offset > i32::MAX
    let mut over_i32 = Vec::new();
    over_i32.extend_from_slice(&0u32.to_le_bytes());
    over_i32.extend_from_slice(&(i32::MAX as u32 + 1).to_le_bytes());
    assert!(decode_utf8_legacy_offsets(&over_i32, 1).is_err());

    // 4. offsets[rows] = 100 > remaining payload len (4)
    let mut trunc = Vec::new();
    trunc.extend_from_slice(&0u32.to_le_bytes());
    trunc.extend_from_slice(&100u32.to_le_bytes());
    trunc.extend_from_slice(b"abcd");
    assert!(decode_utf8_legacy_offsets(&trunc, 1).is_err());

    // 5. rows = usize::MAX table length overflow
    assert!(decode_utf8_legacy_offsets(&[0; 16], usize::MAX).is_err());

    // 6. Negative base in *_i32_into
    let mut offs = Vec::new();
    let mut valid_legacy = Vec::new();
    valid_legacy.extend_from_slice(&0u32.to_le_bytes());
    valid_legacy.extend_from_slice(&1u32.to_le_bytes());
    valid_legacy.push(b'a');
    assert!(decode_utf8_legacy_offsets_i32_into(&valid_legacy, 1, -1, &mut offs).is_err());

    // 7. validate_utf8_offsets_i32 rejections
    assert!(validate_utf8_offsets_i32(&[], 0, 0).is_err());
    assert!(validate_utf8_offsets_i32(&[1, 1], 1, 1).is_err());
    assert!(validate_utf8_offsets_i32(&[0, 5, 3], 2, 10).is_err());
    assert!(validate_utf8_offsets_i32(&[0, 10], 1, 5).is_err());
    assert!(validate_utf8_offsets_i32(&[0, 0], 1, 0).is_ok());

    // 8. validate_utf8_segments_i32: mid-codepoint split offset & invalid UTF-8 payload
    let mb = "🦀a".as_bytes(); // 4-byte emoji + 1-byte 'a' = 5 bytes
    assert!(validate_utf8_segments_i32(&[0, 4, 5], 0, 0, mb).is_ok());
    assert!(validate_utf8_segments_i32(&[10, 14, 15], 0, 10, mb).is_ok());
    assert!(validate_utf8_segments_i32(&[0, 2, 5], 0, 0, mb).is_err());
    assert!(validate_utf8_segments_i32(&[0, 6], 0, 0, mb).is_err());
    assert!(validate_utf8_segments_i32(&[0, 2], 0, 0, &[0xFF, 0xFE]).is_err());
    assert!(validate_utf8_segments_i32(&[0, 5], 0, -1, mb).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f4_varint_boundary_roundtrip",
    tier=2,
    feature="F4",
    description="Exact encode/decode round-trip at LEB128 1/2/3-byte boundaries (0, 1, 127, 128, 16383, 16384)",
)
def t2_f4_varint_boundary_roundtrip(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_varint_offsets, decode_utf8_varint_offsets_u32_into, encode_varint_u32,
    validate_utf8_offsets_i32,
};

#[test]
fn varint_boundary_lengths_roundtrip() {
    let lens = [0usize, 1, 127, 128, 16383, 16384, 0];
    let strings: Vec<String> = lens
        .iter()
        .enumerate()
        .map(|(idx, &n)| {
            let ch = (b'a' + (idx as u8)) as char;
            ch.to_string().repeat(n)
        })
        .collect();

    let mut payload = Vec::new();
    for s in &strings {
        encode_varint_u32(s.len() as u32, &mut payload);
    }
    let expected_data_start = payload.len();
    for s in &strings {
        payload.extend_from_slice(s.as_bytes());
    }

    let (offsets, data_start) = decode_utf8_varint_offsets(&payload, strings.len()).unwrap();
    assert_eq!(data_start, expected_data_start);
    validate_utf8_offsets_i32(&offsets, strings.len(), payload.len() - data_start).unwrap();

    for (i, s) in strings.iter().enumerate() {
        let slice = &payload[data_start + offsets[i] as usize..data_start + offsets[i + 1] as usize];
        assert_eq!(slice, s.as_bytes());
    }

    let mut u32_offs = Vec::new();
    let u32_start = decode_utf8_varint_offsets_u32_into(&payload, strings.len(), &mut u32_offs).unwrap();
    assert_eq!(u32_start, expected_data_start);
    assert_eq!(
        u32_offs.iter().map(|&v| v as i32).collect::<Vec<_>>(),
        offsets
    );
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f4_string_dict_corruption",
    tier=2,
    feature="F4",
    description="Reject truncated, OOM, non-monotonic, out-of-bounds, and invalid-UTF-8 StringDictionary inputs",
)
def t2_f4_string_dict_corruption(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::StringDictionary;

#[test]
fn string_dictionary_corruption() {
    // 1. < 4 bytes header
    assert!(StringDictionary::from_decompressed(&[]).is_err());
    assert!(StringDictionary::from_decompressed(&[1, 0, 0]).is_err());

    // 2. count = u32::MAX (OOM / u16 limit guard)
    assert!(StringDictionary::from_decompressed(&u32::MAX.to_le_bytes()).is_err());

    // 3. offsets[0] != 0
    let mut bad_init = Vec::new();
    bad_init.extend_from_slice(&1u32.to_le_bytes());
    bad_init.extend_from_slice(&1u32.to_le_bytes());
    bad_init.extend_from_slice(&2u32.to_le_bytes());
    bad_init.extend_from_slice(b"ab");
    assert!(StringDictionary::from_decompressed(&bad_init).is_err());

    // 4. Decreasing offsets [0, 5, 2]
    let mut dec = Vec::new();
    dec.extend_from_slice(&2u32.to_le_bytes());
    for v in [0u32, 5, 2] {
        dec.extend_from_slice(&v.to_le_bytes());
    }
    dec.extend_from_slice(b"abcde");
    assert!(StringDictionary::from_decompressed(&dec).is_err());

    // 5. offsets[count] > payload.len()
    let mut oob = Vec::new();
    oob.extend_from_slice(&1u32.to_le_bytes());
    oob.extend_from_slice(&0u32.to_le_bytes());
    oob.extend_from_slice(&10u32.to_le_bytes());
    oob.extend_from_slice(b"ab");
    assert!(StringDictionary::from_decompressed(&oob).is_err());

    // 6. Valid offsets pointing to invalid UTF-8 bytes
    let mut bad_utf8 = Vec::new();
    bad_utf8.extend_from_slice(&1u32.to_le_bytes());
    bad_utf8.extend_from_slice(&0u32.to_le_bytes());
    bad_utf8.extend_from_slice(&3u32.to_le_bytes());
    bad_utf8.extend_from_slice(&[0xFF, 0xFE, 0xFD]);
    assert!(StringDictionary::from_decompressed(&bad_utf8).is_err());

    // 7. Valid empty + non-empty dict + try_get_bytes bounds
    let mut ok = Vec::new();
    ok.extend_from_slice(&2u32.to_le_bytes());
    for v in [0u32, 0, 4] {
        ok.extend_from_slice(&v.to_le_bytes());
    }
    ok.extend_from_slice("🦀".as_bytes());
    let dict = StringDictionary::from_decompressed(&ok).unwrap();
    assert_eq!(dict.empty_code(), Some(0));
    assert_eq!(dict.try_get_bytes(1).unwrap(), "🦀".as_bytes());
    assert!(dict.try_get_bytes(2).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f4_pg_empty_multibyte_utf8",
    tier=2,
    feature="F4",
    description="PG end-to-end oracle parity on empty, 127B/128B/16384B varint boundaries, NULL, and 4-byte UTF-8",
)
def t2_f4_pg_empty_multibyte_utf8(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_utf8")
    lname = ctx.lamina_name("utf8_bnd")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src} VALUES
          (1, ''),
          (2, repeat('a', 127)),
          (3, repeat('b', 128)),
          (4, repeat('c', 16384)),
          (5, NULL),
          (6, repeat('🦀🚀🔥', 45));
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    for sql in (
        f"SELECT id, s FROM {lname} ORDER BY id",
        f"SELECT count(*) AS cnt FROM {lname} WHERE s = ''",
        f"SELECT count(*) AS cnt FROM {lname} WHERE s <> ''",
        f"SELECT count(*) AS cnt, avg(length(s)) AS avg_ch, avg(octet_length(s)) AS avg_oct FROM {lname} WHERE s >= 'b'",
    ):
        oracle_sql = sql.replace(lname, src)
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            oracle_sql,
            schema=ctx.schema_name,
            ordered="ORDER BY" in sql,
            int_cols=("id", "cnt"),
            float_cols=("avg_ch", "avg_oct"),
        )


# ===========================================================================
# F5: BlockPacker / MarkEntry framing & null bitmaps (6 tests)
# ===========================================================================


@test_case(
    id="t2_f5_block_framing_u32_overflow",
    tier=2,
    feature="F5",
    description="Reject u32/u64 overflow in BlockFraming::commit_flushed_block and MarkEntry::read_from",
)
def t2_f5_block_framing_u32_overflow(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::MarkEntry;
use lamina_core::writer_core::BlockFraming;

#[test]
fn block_framing_u32_overflow_rejection() {
    let mut framing = BlockFraming::new(64);
    framing.push_granule_to_pending(b"hello_granule").unwrap();
    let before_offset = framing.bin_offset();
    let before_mrk_len = framing.mrk_buf().len();

    if usize::BITS >= 64 {
        assert!(framing.commit_flushed_block(usize::MAX).is_err());
        assert_eq!(framing.bin_offset(), before_offset);
        assert_eq!(framing.mrk_buf().len(), before_mrk_len);
        assert!(framing.has_pending());
    }

    // Valid commit still works after Err
    framing.commit_flushed_block(8).unwrap();
    assert_eq!(framing.bin_offset(), 8);
    assert!(!framing.has_pending());

    // MarkEntry::read_from rejects offset_in_block + granule_len u32 overflow
    let mut bad = Vec::new();
    bad.extend_from_slice(&0u64.to_le_bytes());
    bad.extend_from_slice(&10u32.to_le_bytes());
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    bad.extend_from_slice(&1u32.to_le_bytes());
    assert!(MarkEntry::read_from(&bad).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f5_oversized_single_granule",
    tier=2,
    feature="F5",
    description="Verify BlockFraming flushes oversized single granule > target_block_bytes intact",
)
def t2_f5_oversized_single_granule(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::{MarkEntry, MARK_ENTRY_BYTES};
use lamina_core::writer_core::BlockFraming;

#[test]
fn oversized_single_granule_exceeds_target() {
    let mut framing = BlockFraming::new(64);
    let small = vec![1u8; 10];
    framing.push_granule_to_pending(&small).unwrap();
    assert!(!framing.should_flush_after_push());

    let big = vec![2u8; 200];
    assert!(framing.should_flush_before_push(big.len()));
    framing.commit_flushed_block(6).unwrap();

    framing.push_granule_to_pending(&big).unwrap();
    assert!(framing.should_flush_after_push());
    framing.commit_flushed_block(120).unwrap();

    let mrk = framing.mrk_buf();
    assert_eq!(mrk.len(), 2 * MARK_ENTRY_BYTES);
    let m0 = MarkEntry::read_from(&mrk[0..MARK_ENTRY_BYTES]).unwrap();
    let m1 = MarkEntry::read_from(&mrk[MARK_ENTRY_BYTES..]).unwrap();
    assert_eq!(m0.uncompressed_len, 10);
    assert_eq!(m0.offset_in_block, 0);
    assert_eq!(m0.granule_len, 10);
    assert_eq!(m1.block_offset, 6);
    assert_eq!(m1.uncompressed_len, 200);
    assert_eq!(m1.offset_in_block, 0);
    assert_eq!(m1.granule_len, 200);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f5_bitmap_non_mult8_edges",
    tier=2,
    feature="F5",
    description="Verify pack_bitmap/bit_is_set bijection at rows = 0, 1, 7, 8, 9, 8191, 8192",
)
def t2_f5_bitmap_non_mult8_edges(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{bit_is_set, pack_bitmap};

#[test]
fn bitmap_non_multiple_of_8_boundaries() {
    for &rows in &[0usize, 1, 7, 8, 9, 8191, 8192] {
        let bits: Vec<bool> = (0..rows).map(|i| (i % 3 == 0) || (i + 1 == rows)).collect();
        let mut out = Vec::new();
        pack_bitmap(&bits, &mut out);
        assert_eq!(out.len(), rows.div_ceil(8), "rows={rows}");
        for (i, &expected) in bits.iter().enumerate() {
            assert_eq!(bit_is_set(&out, i), expected, "rows={rows} i={i}");
        }
        // Padding bits in final byte must be zero
        for pad in rows..(out.len() * 8) {
            assert!(!bit_is_set(&out, pad), "padding bit set at rows={rows} pad={pad}");
        }
    }
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f5_mark_entry_trunc_corrupt",
    tier=2,
    feature="F5",
    description="Reject <24B MarkEntry slices and out-of-bounds offset_in_block+granule_len",
)
def t2_f5_mark_entry_trunc_corrupt(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::MarkEntry;

#[test]
fn mark_entry_truncated_and_corrupt() {
    for len in [0usize, 1, 12, 23] {
        let buf = vec![0u8; len];
        assert!(MarkEntry::read_from(&buf).is_err());
    }

    let bad = MarkEntry {
        block_offset: 0,
        compressed_len: 50,
        uncompressed_len: 100,
        offset_in_block: 80,
        granule_len: 21,
    };
    let mut raw = Vec::new();
    bad.write_to(&mut raw);
    assert!(MarkEntry::read_from(&raw).is_err());

    let edge_zero = MarkEntry {
        block_offset: 4096,
        compressed_len: 12,
        uncompressed_len: 100,
        offset_in_block: 100,
        granule_len: 0,
    };
    let mut edge_raw = Vec::new();
    edge_zero.write_to(&mut edge_raw);
    assert_eq!(MarkEntry::read_from(&edge_raw).unwrap(), edge_zero);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f5_pg_corrupt_mrk_graceful",
    tier=2,
    feature="F5",
    description="PG returns clean SQL ERROR (no crash) when col_0.mrk is truncated/corrupt on disk",
)
def t2_f5_pg_corrupt_mrk_graceful(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_bad_mrk")
    lname = ctx.lamina_name("bad_mrk")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, v bigint);
        INSERT INTO {src} SELECT g, g * 10 FROM generate_series(1, 100) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    # Cache-avoidance invariant: NEVER query lname before corrupting on disk!
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1, parts
    part_dir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    bundle_path = part_dir / "part.bundle"
    if bundle_path.is_file():
        bundle_path.unlink()
    mrk_path = part_dir / "col_0.mrk"
    mrk_path.write_bytes(b"\x00\x01\x02\x03\x04")

    with ctx.open_session(on_error_stop=False) as sess:
        _assert_sql_error(
            ctx,
            f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT id, v FROM {lname} WHERE v >= 0 ORDER BY id')}) AS q;",
            sess=sess,
        )
        assert sess.execute("SELECT 1;", check=True).stdout.strip() == "1"
    assert pg_isready(ctx.cfg)


@test_case(
    id="t2_f5_pg_corrupt_bin_graceful",
    tier=2,
    feature="F5",
    description="PG returns clean SQL ERROR (no crash) when col_0.bin is truncated/corrupt on disk",
)
def t2_f5_pg_corrupt_bin_graceful(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_bad_bin")
    lname = ctx.lamina_name("bad_bin")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, v bigint);
        INSERT INTO {src} SELECT g, g * 10 FROM generate_series(1, 100) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    # Cache-avoidance invariant: NEVER query lname before corrupting on disk!
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1, parts
    part_dir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    bin_path = part_dir / "col_0.bin"
    assert bin_path.is_file(), f"Missing {bin_path}"
    bin_path.write_bytes(b"\xDE\xAD")

    with ctx.open_session(on_error_stop=False) as sess:
        _assert_sql_error(
            ctx,
            f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT id, v FROM {lname} WHERE v >= 0 ORDER BY id')}) AS q;",
            sess=sess,
        )
        assert sess.execute("SELECT 1;", check=True).stdout.strip() == "1"
    assert pg_isready(ctx.cfg)


# ===========================================================================
# F6: PrimaryKeyIndex::encode / decode & StringZoneMap corruption (6 tests)
# ===========================================================================


@test_case(
    id="t2_f6_pk_idx_oom_guard_u32_max",
    tier=2,
    feature="F6",
    description="Reject num_entries=u32::MAX and num_keys=u32::MAX in PrimaryKeyIndex::decode without OOM panic",
)
def t2_f6_pk_idx_oom_guard_u32_max(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::PrimaryKeyIndex;
use std::panic::catch_unwind;

#[test]
fn pk_index_oom_guard_u32_max() {
    let mut bad_entries = Vec::new();
    bad_entries.extend_from_slice(b"IDX1");
    bad_entries.extend_from_slice(&1u32.to_le_bytes());
    bad_entries.extend_from_slice(&u32::MAX.to_le_bytes());
    bad_entries.push(4); // ColType::I64
    let res1 = catch_unwind(|| PrimaryKeyIndex::decode(&bad_entries));
    assert!(matches!(res1, Ok(Err(_))), "expected Ok(Err(_)), got {res1:?}");

    let mut bad_keys = Vec::new();
    bad_keys.extend_from_slice(b"IDX1");
    bad_keys.extend_from_slice(&u32::MAX.to_le_bytes());
    bad_keys.extend_from_slice(&1u32.to_le_bytes());
    let res2 = catch_unwind(|| PrimaryKeyIndex::decode(&bad_keys));
    assert!(matches!(res2, Ok(Err(_))), "expected Ok(Err(_)), got {res2:?}");
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f6_pk_idx_trunc_hdr_payload",
    tier=2,
    feature="F6",
    description="Reject bad magic, <12B header, missing key_types, and truncated scalar/utf8 payloads",
)
def t2_f6_pk_idx_trunc_hdr_payload(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::PrimaryKeyIndex;

#[test]
fn pk_index_truncated_header_and_payload() {
    assert!(PrimaryKeyIndex::decode(b"").is_err());
    assert!(PrimaryKeyIndex::decode(b"IDX1\x00").is_err());
    assert!(PrimaryKeyIndex::decode(b"BAD!\x01\x00\x00\x00\x01\x00\x00\x00\x04").is_err());

    // Valid header claiming 1 key, 1 entry, missing key_types
    let mut no_kt = Vec::new();
    no_kt.extend_from_slice(b"IDX1");
    no_kt.extend_from_slice(&1u32.to_le_bytes());
    no_kt.extend_from_slice(&1u32.to_le_bytes());
    assert!(PrimaryKeyIndex::decode(&no_kt).is_err());

    // I64 key, present=1, only 3 bytes
    let mut short_i64 = no_kt.clone();
    short_i64.push(4);
    short_i64.push(1);
    short_i64.extend_from_slice(&[1, 2, 3]);
    assert!(PrimaryKeyIndex::decode(&short_i64).is_err());

    // Utf8 key, present=1, len=100, only 5 bytes
    let mut short_utf8 = no_kt;
    short_utf8.push(8);
    short_utf8.push(1);
    short_utf8.extend_from_slice(&100u32.to_le_bytes());
    short_utf8.extend_from_slice(b"hello");
    assert!(PrimaryKeyIndex::decode(&short_utf8).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f6_pk_idx_invalid_tag_present",
    tier=2,
    feature="F6",
    description="Reject unknown ColType tags (0, 9, 255), invalid present byte, and Utf8 len=u32::MAX",
)
def t2_f6_pk_idx_invalid_tag_present(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::PrimaryKeyIndex;

#[test]
fn pk_index_invalid_tag_and_present_byte() {
    for bad_tag in [0u8, 9, 255] {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"IDX1");
        buf.extend_from_slice(&1u32.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.push(bad_tag);
        assert!(PrimaryKeyIndex::decode(&buf).is_err(), "tag={bad_tag}");
    }

    // Invalid present tag (2)
    let mut bad_present = Vec::new();
    bad_present.extend_from_slice(b"IDX1");
    bad_present.extend_from_slice(&1u32.to_le_bytes());
    bad_present.extend_from_slice(&1u32.to_le_bytes());
    bad_present.push(4); // I64
    bad_present.push(2); // invalid present
    bad_present.extend_from_slice(&0i64.to_le_bytes());
    assert!(PrimaryKeyIndex::decode(&bad_present).is_err());

    // Utf8 len = u32::MAX
    let mut huge_str = Vec::new();
    huge_str.extend_from_slice(b"IDX1");
    huge_str.extend_from_slice(&1u32.to_le_bytes());
    huge_str.extend_from_slice(&1u32.to_le_bytes());
    huge_str.push(8); // Utf8
    huge_str.push(1);
    huge_str.extend_from_slice(&u32::MAX.to_le_bytes());
    huge_str.extend_from_slice(b"abc");
    assert!(PrimaryKeyIndex::decode(&huge_str).is_err());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f6_pk_idx_invalid_utf8_key",
    tier=2,
    feature="F6",
    description="Reject invalid UTF-8 bytes in ColType::Utf8 PrimaryKeyIndex entries",
)
def t2_f6_pk_idx_invalid_utf8_key(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn pk_index_invalid_utf8_key() {
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::Utf8],
        entries: vec![vec![KeyValue::Utf8("abc".into())]],
    };
    let mut bytes = idx.encode();
    let n = bytes.len();
    bytes[n - 3] = 0xFF;
    bytes[n - 2] = 0xFE;
    bytes[n - 1] = 0x80;
    let err = PrimaryKeyIndex::decode(&bytes).unwrap_err();
    assert!(err.to_lowercase().contains("utf8"), "unexpected err: {err}");
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f6_pk_idx_f64_nan_bit_exact",
    tier=2,
    feature="F6",
    description="Verify PrimaryKeyIndex encode/decode preserves NaN payload bits, -0.0, +/-inf, and Null",
)
def t2_f6_pk_idx_f64_nan_bit_exact(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn pk_index_f64_nan_bit_exact_roundtrip() {
    let custom_nan = f64::from_bits(0x7ff8_0000_0000_1234);
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::F64, ColType::Utf8],
        entries: vec![
            vec![KeyValue::F64(f64::NEG_INFINITY), KeyValue::Utf8("a".into())],
            vec![KeyValue::F64(-0.0), KeyValue::Utf8("".into())],
            vec![KeyValue::F64(f64::NAN), KeyValue::Utf8("nan".into())],
            vec![KeyValue::F64(custom_nan), KeyValue::Utf8("cnan".into())],
            vec![KeyValue::Null, KeyValue::Null],
        ],
    };
    let encoded = idx.encode();
    let decoded = PrimaryKeyIndex::decode(&encoded).unwrap();
    assert_eq!(decoded.key_types, idx.key_types);
    assert_eq!(decoded.entries.len(), idx.entries.len());

    let bits = |kv: &KeyValue| -> u64 {
        match kv {
            KeyValue::F64(v) => v.to_bits(),
            other => panic!("expected F64, got {other:?}"),
        }
    };
    assert_eq!(bits(&decoded.entries[0][0]), f64::NEG_INFINITY.to_bits());
    assert_eq!(bits(&decoded.entries[1][0]), (-0.0f64).to_bits());
    assert_eq!(bits(&decoded.entries[2][0]), f64::NAN.to_bits());
    assert_eq!(bits(&decoded.entries[3][0]), custom_nan.to_bits());
    assert_eq!(decoded.entries[4], vec![KeyValue::Null, KeyValue::Null]);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f6_string_zm_corrupt_prefix",
    tier=2,
    feature="F6",
    description="Reject truncated StringZoneMap slices and corrupt prefix_len > 16 without panicking",
)
def t2_f6_string_zm_corrupt_prefix(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, StringZoneMap};

#[test]
fn string_zonemap_corrupt_prefix_len_and_trunc() {
    for len in [1usize, 39, 41] {
        let buf = vec![0u8; len];
        assert!(ColumnZoneMaps::decode(ColType::Utf8, &buf).is_err());
    }
    assert!(StringZoneMap::read_from(&[0u8; 39]).is_err());

    let make_zm_bytes = |min_len: u16, max_len: u16| -> Vec<u8> {
        let mut b = Vec::with_capacity(40);
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(&min_len.to_le_bytes());
        b.extend_from_slice(&max_len.to_le_bytes());
        b.extend_from_slice(&[b'a'; 16]);
        b.extend_from_slice(&[b'z'; 16]);
        b
    };

    for (min_l, max_l) in [(17u16, 16u16), (0x8000u16 | 17u16, 5u16), (4u16, 17u16)] {
        let raw = make_zm_bytes(min_l, max_l);
        assert!(StringZoneMap::read_from(&raw).is_err(), "min={min_l} max={max_l}");
        assert!(
            ColumnZoneMaps::decode(ColType::Utf8, &raw).is_err(),
            "min={min_l} max={max_l}"
        );
    }

    let ok_unbounded = make_zm_bytes(0x8000 | 16, u16::MAX);
    let zm = StringZoneMap::read_from(&ok_unbounded).unwrap();
    assert!(zm.has_empty());
    assert!(zm.max_bytes().is_none());
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


# ===========================================================================
# F7: Prefix-truncated StringZoneMap pruning soundness (6 tests)
# ===========================================================================


@test_case(
    id="t2_f7_has_empty_bit15_and_neq",
    tier=2,
    feature="F7",
    description="Verify bit-15 has_empty flag vs min_bytes, min_non_empty_bytes, = '', and <> '' pruning",
)
def t2_f7_has_empty_bit15_and_neq(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn has_empty_bit15_min_bytes_and_neq_empty() {
    let zm_mix = StringZoneMap::from_min_max_with_empty(0, true, Some(b"zebra"), Some(b"zebra"));
    assert_ne!(zm_mix.min_prefix_len & 0x8000, 0);
    assert!(zm_mix.has_empty());
    assert_eq!(zm_mix.min_bytes(), b"");
    assert_eq!(zm_mix.min_non_empty_bytes(), Some(b"zebra".as_slice()));

    let zm_all_empty = StringZoneMap::from_min_max_with_empty(0, true, None, Some(b""));
    assert!(zm_all_empty.has_empty());
    assert_eq!(zm_all_empty.min_bytes(), b"");
    assert_eq!(zm_all_empty.min_non_empty_bytes(), None);
    assert_eq!(zm_all_empty.max_bytes(), Some(b"".as_slice()));

    let zm_no_empty = StringZoneMap::from_min_max_with_empty(0, false, Some(b"apple"), Some(b"banana"));
    assert_eq!(zm_no_empty.min_prefix_len & 0x8000, 0);
    assert!(!zm_no_empty.has_empty());
    assert_eq!(zm_no_empty.min_bytes(), b"apple");

    let czm = ColumnZoneMaps::Utf8(vec![zm_mix, zm_all_empty, zm_no_empty]);
    let empty_kv = KeyValue::Utf8(String::new());
    assert!(czm.may_match_eq(ColType::Utf8, 0, &empty_kv, 10));
    assert!(czm.may_match_eq(ColType::Utf8, 1, &empty_kv, 10));
    assert!(!czm.may_match_eq(ColType::Utf8, 2, &empty_kv, 10));

    assert!(may_match_neq(&czm, ColType::Utf8, 0, &empty_kv, 10));
    assert!(!may_match_neq(&czm, ColType::Utf8, 1, &empty_kv, 10));
    assert!(may_match_neq(&czm, ColType::Utf8, 2, &empty_kv, 10));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f7_long_common_prefix_b17",
    tier=2,
    feature="F7",
    description="Zero false negatives when >16B strings share an identical 16-byte prefix and differ at byte 17",
)
def t2_f7_long_common_prefix_b17(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn long_common_prefix_byte17_diff() {
    let zm = StringZoneMap::from_min_max_with_empty(
        0,
        false,
        Some(b"0123456789abcdefa"),
        Some(b"0123456789abcdefz"),
    );
    assert_eq!(zm.min_bytes(), b"0123456789abcdef");
    assert_eq!(zm.max_bytes(), Some(b"0123456789abcdeg".as_slice()));

    let czm = ColumnZoneMaps::Utf8(vec![zm]);
    for suffix in ["a", "m", "z"] {
        let s = format!("0123456789abcdef{suffix}");
        let kv = KeyValue::Utf8(s);
        assert!(czm.may_match_eq(ColType::Utf8, 0, &kv, 100));
    }
    let after = KeyValue::Utf8("0123456789abcdeh".into());
    assert!(!czm.may_match_eq(ColType::Utf8, 0, &after, 100));

    let lo = KeyValue::Utf8("0123456789abcdefa".into());
    let hi = KeyValue::Utf8("0123456789abcdefz".into());
    assert!(czm.may_match_range(ColType::Utf8, 0, Some((&lo, false)), None, 100));
    assert!(czm.may_match_range(ColType::Utf8, 0, None, Some((&hi, false)), 100));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f7_all_0xff_unbounded_sentinel",
    tier=2,
    feature="F7",
    description="Verify 16B vs >16B 0xFF max prefix carry-overflow to u16::MAX unbounded sentinel",
)
def t2_f7_all_0xff_unbounded_sentinel(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn all_0xff_prefix_unbounded_sentinel() {
    let zm_exact_16 = StringZoneMap::from_min_max_with_empty(
        0,
        false,
        Some(b"a"),
        Some(&[0xFFu8; 16]),
    );
    assert_eq!(zm_exact_16.max_prefix_len, 16);
    assert_eq!(zm_exact_16.max_bytes(), Some([0xFFu8; 16].as_slice()));

    let zm_over_16 = StringZoneMap::from_min_max_with_empty(
        0,
        false,
        Some(b"a"),
        Some(&[0xFFu8; 17]),
    );
    assert_eq!(zm_over_16.max_prefix_len, u16::MAX);
    assert_eq!(zm_over_16.max_bytes(), None);

    // High valid UTF-8 max >16B (\u{10FFFF} repeats = \xF4\x8F\xBF\xBF...)
    let max_utf8 = "\u{10FFFF}".repeat(6);
    let zm_utf8 = StringZoneMap::from_min_max_with_empty(
        0,
        false,
        Some(b"a"),
        Some(max_utf8.as_bytes()),
    );
    let czm = ColumnZoneMaps::Utf8(vec![zm_utf8, zm_over_16]);
    let target = KeyValue::Utf8(max_utf8);
    assert!(czm.may_match_eq(ColType::Utf8, 0, &target, 10));
    assert!(czm.may_match_range(ColType::Utf8, 0, Some((&target, true)), None, 10));
    assert!(may_match_neq(&czm, ColType::Utf8, 0, &target, 10));
    assert!(czm.may_match_range(ColType::Utf8, 1, Some((&target, false)), None, 10));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f7_all_null_granule_pruning",
    tier=2,
    feature="F7",
    description="All-NULL StringZoneMap prunes eq, range, and neq for full and partial tail granules",
)
def t2_f7_all_null_granule_pruning(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn all_null_granule_pruning() {
    let zm_full = StringZoneMap::from_min_max_with_empty(8192, false, None, None);
    let zm_tail = StringZoneMap::from_min_max_with_empty(17, false, None, None);
    let zm_one_non_null = StringZoneMap::from_min_max_with_empty(16, false, Some(b"x"), Some(b"x"));
    let czm = ColumnZoneMaps::Utf8(vec![zm_full, zm_tail, zm_one_non_null]);

    let empty = KeyValue::Utf8(String::new());
    let z = KeyValue::Utf8("z".into());
    for (g, g_rows) in [(0usize, 8192usize), (1usize, 17usize)] {
        assert!(!czm.may_match_eq(ColType::Utf8, g, &empty, g_rows));
        assert!(!czm.may_match_eq(ColType::Utf8, g, &z, g_rows));
        assert!(!czm.may_match_range(ColType::Utf8, g, None, None, g_rows));
        assert!(!czm.may_match_range(ColType::Utf8, g, Some((&empty, true)), Some((&z, true)), g_rows));
        assert!(!may_match_neq(&czm, ColType::Utf8, g, &empty, g_rows));
        assert!(!may_match_neq(&czm, ColType::Utf8, g, &z, g_rows));
    }
    assert!(czm.may_match_range(ColType::Utf8, 2, None, None, 17));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f7_may_match_neq_gt16b_vs_le16b",
    tier=2,
    feature="F7",
    description="Constant <=16B granule prunes exact neq, whereas >16B constant granule stays conservative",
)
def t2_f7_may_match_neq_gt16b_vs_le16b(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn may_match_neq_gt16b_vs_le16b_constant() {
    let s16 = b"const_16_bytes__";
    let s17 = b"const_17_bytes__X";
    let zm16 = StringZoneMap::from_min_max_with_empty(0, false, Some(s16), Some(s16));
    let zm17 = StringZoneMap::from_min_max_with_empty(0, false, Some(s17), Some(s17));
    let czm = ColumnZoneMaps::Utf8(vec![zm16, zm17]);

    assert!(!may_match_neq(
        &czm,
        ColType::Utf8,
        0,
        &KeyValue::Utf8(String::from_utf8(s16.to_vec()).unwrap()),
        100
    ));
    assert!(may_match_neq(
        &czm,
        ColType::Utf8,
        1,
        &KeyValue::Utf8(String::from_utf8(s17.to_vec()).unwrap()),
        100
    ));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f7_pg_multi_granule_empty_0xff",
    tier=2,
    feature="F7",
    description="PG 3-granule StringZoneMap oracle parity with all-NULL, '', >16B shared prefix, and high UTF-8",
)
def t2_f7_pg_multi_granule_empty_0xff(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_szm")
    lname = ctx.lamina_name("szm_g3")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src}
        SELECT g,
          CASE
            WHEN g <= 8192 THEN NULL
            WHEN g = 8193 THEN ''
            WHEN g <= 16384 THEN 'pfx_0123456789ab_' || lpad(((g - 8193) % 999)::text, 3, '0')
            WHEN g = 20000 THEN repeat(chr(1114111), 6)
            ELSE 'const_16_bytes__'
          END
        FROM generate_series(1, 20000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    zm_entries = helpers.read_zone_map_entries(pdir / "col_1.mm", "utf8")
    assert len(zm_entries) == 3, zm_entries
    assert zm_entries[0]["null_count"] == 8192
    assert zm_entries[1]["has_empty"] is True

    preds = (
        "s = ''",
        "s <> ''",
        "s = 'pfx_0123456789ab_500'",
        "s <> 'const_16_bytes__'",
        "s >= 'pfx_0123456789ab_900'",
        "s <= ''",
        "s IS NULL",
    )
    for pred in preds:
        sql = f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx FROM {lname} WHERE {pred}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt", "mn", "mx"),
        )


# ===========================================================================
# F8: Sparse PrimaryKeyIndex::range_for_prefix & cmp_asc_nulls_last (6 tests)
# ===========================================================================


@test_case(
    id="t2_f8_null_last_vs_nan_total_cmp",
    tier=2,
    feature="F8",
    description="Verify cmp_asc_nulls_last strict total order across F64 (total_cmp), Utf8, I64, and Null",
)
def t2_f8_null_last_vs_nan_total_cmp(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::KeyValue;
use std::cmp::Ordering;

fn check_total_order(ordered: &[KeyValue]) {
    for (i, a) in ordered.iter().enumerate() {
        assert_eq!(a.cmp_asc_nulls_last(a), Ordering::Equal);
        for (j, b) in ordered.iter().enumerate() {
            let expected = i.cmp(&j);
            assert_eq!(a.cmp_asc_nulls_last(b), expected, "i={i} j={j}");
            assert_eq!(b.cmp_asc_nulls_last(a), expected.reverse(), "i={i} j={j}");
            for (k, c) in ordered.iter().enumerate() {
                if i < j && j < k {
                    assert_eq!(a.cmp_asc_nulls_last(c), Ordering::Less);
                }
            }
        }
    }
}

#[test]
fn null_last_vs_nan_total_cmp_order() {
    check_total_order(&[
        KeyValue::F64(f64::NEG_INFINITY),
        KeyValue::F64(-0.0),
        KeyValue::F64(0.0),
        KeyValue::F64(1.0),
        KeyValue::F64(f64::INFINITY),
        KeyValue::F64(f64::NAN),
        KeyValue::Null,
    ]);
    check_total_order(&[
        KeyValue::Utf8(String::new()),
        KeyValue::Utf8("A".into()),
        KeyValue::Utf8("a".into()),
        KeyValue::Utf8("\u{10FFFF}".into()),
        KeyValue::Null,
    ]);
    check_total_order(&[
        KeyValue::I64(i64::MIN),
        KeyValue::I64(0),
        KeyValue::I64(i64::MAX),
        KeyValue::Null,
    ]);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f8_dup_keys_span_granules",
    tier=2,
    feature="F8",
    description="Verify range_for_prefix includes first.saturating_sub(1) when duplicates span granules",
)
def t2_f8_dup_keys_span_granules(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn duplicate_keys_spanning_granule_boundaries() {
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32, ColType::Utf8],
        entries: vec![
            vec![KeyValue::I32(10), KeyValue::Utf8("a".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("a".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("b".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("z".into())],
            vec![KeyValue::I32(30), KeyValue::Utf8("a".into())],
        ],
    };
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(20)]), (0, 4));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(25)]), (3, 4));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(5)]), (0, 0));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(15)]), (0, 1));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(99)]), (4, 5));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f8_empty_idx_and_prefix_edges",
    tier=2,
    feature="F8",
    description="Verify range_for_prefix on empty index, empty prefix, oversized prefix, and 1-granule index",
)
def t2_f8_empty_idx_and_prefix_edges(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn empty_index_empty_prefix_oversized_prefix() {
    let empty_idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32],
        entries: vec![],
    };
    assert_eq!(empty_idx.range_for_prefix(&[KeyValue::I32(1)]), (0, 0));

    let single = PrimaryKeyIndex {
        key_types: vec![ColType::I32],
        entries: vec![vec![KeyValue::I32(42)]],
    };
    assert_eq!(single.range_for_prefix(&[]), (0, 1));
    assert_eq!(
        single.range_for_prefix(&[KeyValue::I32(42), KeyValue::I32(99)]),
        (0, 1)
    );
    assert_eq!(single.range_for_prefix(&[KeyValue::I32(100)]), (0, 1));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f8_composite_null_pk_granules",
    tier=2,
    feature="F8",
    description="Verify range_for_prefix with trailing Null and composite [Null, Null] granules",
)
def t2_f8_composite_null_pk_granules(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn all_null_prefix_and_composite_null_granules() {
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32, ColType::Utf8],
        entries: vec![
            vec![KeyValue::I32(10), KeyValue::Utf8("a".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("z".into())],
            vec![KeyValue::I32(20), KeyValue::Null],
            vec![KeyValue::Null, KeyValue::Utf8("a".into())],
            vec![KeyValue::Null, KeyValue::Null],
        ],
    };
    assert_eq!(idx.range_for_prefix(&[KeyValue::Null]), (2, 5));
    assert_eq!(
        idx.range_for_prefix(&[KeyValue::I32(20), KeyValue::Null]),
        (1, 3)
    );
    assert_eq!(
        idx.range_for_prefix(&[KeyValue::Null, KeyValue::Null]),
        (3, 5)
    );
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f8_f64_nan_neg_zero_pk_search",
    tier=2,
    feature="F8",
    description="Verify F64 total_cmp search in PrimaryKeyIndex with -inf, -0.0, +0.0, +inf, NaN, Null",
)
def t2_f8_f64_nan_neg_zero_pk_search(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn f64_nan_and_neg_zero_pk_search() {
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::F64, ColType::I32],
        entries: vec![
            vec![KeyValue::F64(f64::NEG_INFINITY), KeyValue::I32(1)],
            vec![KeyValue::F64(-0.0), KeyValue::I32(2)],
            vec![KeyValue::F64(0.0), KeyValue::I32(3)],
            vec![KeyValue::F64(1.5), KeyValue::I32(4)],
            vec![KeyValue::F64(f64::INFINITY), KeyValue::I32(5)],
            vec![KeyValue::F64(f64::NAN), KeyValue::I32(6)],
            vec![KeyValue::Null, KeyValue::I32(7)],
        ],
    };
    let (lo_nan, hi_nan) = idx.range_for_prefix(&[KeyValue::F64(f64::NAN)]);
    assert!(lo_nan <= 5 && 5 < hi_nan, "range=({lo_nan}, {hi_nan})");

    let (lo_nz, hi_nz) = idx.range_for_prefix(&[KeyValue::F64(-0.0)]);
    assert!(lo_nz <= 1 && 1 < hi_nz, "range=({lo_nz}, {hi_nz})");

    let (lo_pz, hi_pz) = idx.range_for_prefix(&[KeyValue::F64(0.0)]);
    assert!(lo_pz <= 2 && 2 < hi_pz, "range=({lo_pz}, {hi_pz})");
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f8_pg_sorted_dup_null_bounds",
    tier=2,
    feature="F8",
    description="PG 4-granule sorted table with duplicate keys spanning granule boundaries and NULLs",
)
def t2_f8_pg_sorted_dup_null_bounds(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_pk")
    lname = ctx.lamina_name("pk_g4")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, k1 int, k2 text);
        INSERT INTO {src}
        SELECT g,
          CASE
            WHEN g <= 4000 THEN 10
            WHEN g <= 18000 THEN 42
            WHEN g <= 22000 THEN 100
            ELSE NULL
          END,
          CASE
            WHEN g % 4 = 0 THEN NULL
            WHEN g % 4 = 1 THEN 'a'
            WHEN g % 4 = 2 THEN 'b'
            ELSE 'c'
          END
        FROM generate_series(1, 25000) AS g;
        SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['k1', 'k2']);
        """
    )
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert pinfo["has_primary_idx"] is True, pinfo

    for pred in (
        "k1 = 42",
        "k1 = 42 AND k2 = 'b'",
        "k1 IS NULL",
        "k1 = -999999",
        "k1 = 43",
    ):
        sql = f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx FROM {lname} WHERE {pred}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt", "mn", "mx"),
        )


# ===========================================================================
# F9: Trigram Bloom filter soundness & bounds (6 tests)
# ===========================================================================


@test_case(
    id="t2_f9_short_strings_lt3_bloom",
    tier=2,
    feature="F9",
    description="Strings <3 bytes are no-ops on insert and conservatively true on trigram_bloom_may_contain",
)
def t2_f9_short_strings_lt3_bloom(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::{trigram_bloom_insert, trigram_bloom_may_contain};

#[test]
fn short_strings_lt3_insert_and_query() {
    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];
    trigram_bloom_insert(&mut bf, b"");
    trigram_bloom_insert(&mut bf, b"a");
    trigram_bloom_insert(&mut bf, b"ab");
    assert_eq!(bf, [0u8; BLOOM_BYTES_PER_GRANULE]);

    assert!(trigram_bloom_may_contain(&bf, b""));
    assert!(trigram_bloom_may_contain(&bf, b"a"));
    assert!(trigram_bloom_may_contain(&bf, b"ab"));
    assert!(!trigram_bloom_may_contain(&bf, b"abc"));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f9_short_bf_slice_fallback",
    tier=2,
    feature="F9",
    description="trigram_bloom_may_contain returns conservative true for short bf slices (<8192) without panic",
)
def t2_f9_short_bf_slice_fallback(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::trigram_bloom_may_contain;

#[test]
fn short_or_empty_bf_slice_safe_fallback() {
    for len in [0usize, 1, 4096, 8191] {
        let bf = vec![0u8; len];
        assert!(trigram_bloom_may_contain(&bf, b"abc"), "len={len}");
    }
    assert!(!trigram_bloom_may_contain(&[0u8; 8192], b"abc"));
    assert!(!trigram_bloom_may_contain(&[0u8; 8193], b"abc"));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f9_binary_00_ff_4byte_utf8",
    tier=2,
    feature="F9",
    description="Zero false negatives and in-bounds indices for 0x00/0xFF binary and 4-byte UTF-8 trigrams",
)
def t2_f9_binary_00_ff_4byte_utf8(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::{trigram_bloom_bits, trigram_bloom_insert, trigram_bloom_may_contain};

#[test]
fn binary_0x00_0xff_and_4byte_utf8_trigrams() {
    for (b0, b1, b2) in [(0u8, 0u8, 0u8), (0xFF, 0xFF, 0xFF), (0xF0, 0x9F, 0x9A)] {
        let (h1, h2) = trigram_bloom_bits(b0, b1, b2);
        assert!((h1 >> 3) < BLOOM_BYTES_PER_GRANULE);
        assert!((h2 >> 3) < BLOOM_BYTES_PER_GRANULE);
    }

    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];
    let samples: [&[u8]; 4] = [
        b"\x00\x00\x00",
        b"\xFF\xFF\xFF",
        b"a\x00b\xFFc",
        "🚀🔥💧".as_bytes(),
    ];
    for s in samples {
        trigram_bloom_insert(&mut bf, s);
    }
    for s in samples {
        for len in 3..=s.len() {
            for start in 0..=(s.len() - len) {
                assert!(trigram_bloom_may_contain(&bf, &s[start..start + len]));
            }
        }
    }
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f9_rolling_matches_windows3",
    tier=2,
    feature="F9",
    description="Rolling 24-bit trigram_bloom_insert matches trigram_bloom_bits over windows(3)",
)
def t2_f9_rolling_matches_windows3(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::{trigram_bloom_bits, trigram_bloom_insert};

#[test]
fn rolling_window_matches_windows3() {
    let payloads: Vec<Vec<u8>> = vec![
        b"abc".to_vec(),
        b"abababababab".to_vec(),
        (0u16..1024).map(|i| ((i * 37 + 13) & 0xFF) as u8).collect(),
    ];
    for payload in payloads {
        let mut bf1 = [0u8; BLOOM_BYTES_PER_GRANULE];
        trigram_bloom_insert(&mut bf1, &payload);

        let mut bf2 = [0u8; BLOOM_BYTES_PER_GRANULE];
        for w in payload.windows(3) {
            let (h1, h2) = trigram_bloom_bits(w[0], w[1], w[2]);
            bf2[h1 >> 3] |= 1u8 << (h1 & 7);
            bf2[h2 >> 3] |= 1u8 << (h2 & 7);
        }
        assert_eq!(bf1, bf2);
    }
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f9_pg_like_edge_4byte_utf8",
    tier=2,
    feature="F9",
    description="PG Plain+.bf LIKE parity on '%%', '', 2-char '%ab%', 4-byte '%🚀%', prefix, suffix, and NOT LIKE",
)
def t2_f9_pg_like_edge_4byte_utf8(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_bf")
    lname = ctx.lamina_name("bf_like")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src}
        SELECT g,
          CASE
            WHEN g = 1 THEN ''
            WHEN g = 2 THEN 'ab'
            WHEN g = 3 THEN '🚀🔥'
            ELSE 'pfx' || lpad(g::text, 6, '0') || '_🚀_ab_mid_payload_' ||
                 CASE WHEN g % 100 = 99 THEN 'sfx99' ELSE 'tail0' END
          END
        FROM generate_series(1, 70000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert any(fname.endswith(".bf") for fname in pinfo["file_sizes"]), pinfo["file_sizes"]

    for pred in (
        "s LIKE '%%'",
        "s LIKE ''",
        "s LIKE '%ab%'",
        "s LIKE '%🚀%'",
        "s LIKE 'pfx00001%'",
        "s LIKE '%sfx99'",
        "s NOT LIKE '%ab%'",
        "s LIKE '%absentneedlexyz%'",
    ):
        sql = f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx FROM {lname} WHERE {pred}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt", "mn", "mx"),
        )


@test_case(
    id="t2_f9_pg_like_underscore_esc_neg",
    tier=2,
    feature="F9",
    description="PG rejects unsupported LIKE '_', internal '%', and ESCAPE patterns cleanly without crash",
)
def t2_f9_pg_like_underscore_esc_neg(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_like_neg")
    lname = ctx.lamina_name("like_neg")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src} VALUES (1, 'a_b'), (2, 'axb'), (3, 'a%b');
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    with ctx.open_session(on_error_stop=False) as sess:
        for pat in (
            "s LIKE 'a_b'",
            "s LIKE '%a%b%'",
            "s LIKE '%a%' ESCAPE '!'",
            r"s LIKE 'a\b'",
        ):
            _assert_sql_error(
                ctx,
                f"SELECT q::text FROM lamina.query({sql_literal(f'SELECT count(*) FROM {lname} WHERE {pat}')}) AS q;",
                sess=sess,
            )
        rows = oracle.query_lamina(sess, f"SELECT count(*) AS cnt FROM {lname} WHERE s LIKE '%x%'")
        assert rows == [{"cnt": 1}], rows


# ===========================================================================
# F10: Zone-map 0-data-read aggregate fast path & F64 NaN fix (6 tests)
# ===========================================================================


@test_case(
    id="t2_f10_all_nan_zero_nulls_core",
    tier=2,
    feature="F10",
    description="Verify encode_f64_granule + zone-map agg & pruning on all-NaN granule with zero NULLs",
)
def t2_f10_all_nan_zero_nulls_core(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::{accumulate_fixed_zone_map, ColAggState};
use lamina_core::filter_zm::may_match_neq;
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue};
use lamina_core::writer_core::encode_f64_granule;

#[test]
fn all_nan_granule_zero_nulls_lamina_core() {
    let vals = [f64::NAN; 16];
    let mut gbuf = Vec::new();
    let (zm, has_nulls) = encode_f64_granule(&vals, None, &mut gbuf);
    assert!(!has_nulls);
    assert_eq!(zm.null_count, 0);

    let mut st = ColAggState::new();
    accumulate_fixed_zone_map(&mut st, ColType::F64, &zm, vals.len());
    assert_eq!(st.count, 16);
    assert!(st.min_f64.unwrap().is_nan(), "expected NaN min, got {:?}", st.min_f64);
    assert!(st.max_f64.unwrap().is_nan(), "expected NaN max, got {:?}", st.max_f64);
    assert!(st.sum_f64.is_nan(), "expected NaN sum, got {:?}", st.sum_f64);

    let czm = ColumnZoneMaps::Fixed(vec![zm]);
    assert!(
        may_match_neq(&czm, ColType::F64, 0, &KeyValue::F64(0.0), vals.len()),
        "all-NaN granule must NOT be pruned by f <> 0.0"
    );
    assert!(
        czm.may_match_range(ColType::F64, 0, Some((&KeyValue::F64(1.0), false)), None, vals.len()),
        "all-NaN granule must NOT be treated as 0.0 <= 1.0 by range pruning"
    );
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f10_pg_all_nan_0data_aggs",
    tier=2,
    feature="F10",
    description="PG 0-data-read aggregate parity on 8192-row all-NaN granule (null_count == 0)",
)
def t2_f10_pg_all_nan_0data_aggs(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_all_nan")
    lname = ctx.lamina_name("all_nan")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, f double precision);
        INSERT INTO {src} SELECT g, 'NaN'::float8 FROM generate_series(1, 8192) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) == 1, parts
    pdir = helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    zms = helpers.read_zone_map_entries(pdir / "col_1.mm", "f64")
    assert len(zms) == 1, zms
    zm = zms[0]
    assert zm["null_count"] == 0, zm
    assert math.isnan(zm["min"]), zm
    assert math.isnan(zm["max"]), zm
    assert math.isnan(zm["sum"]), zm

    sql = f"SELECT count(*) AS cs, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname}"
    prof = oracle.profile_lamina(ctx.cfg, sql, schema=ctx.schema_name)
    assert prof.get("engine") == "native_v2", prof
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        sql,
        sql.replace(lname, src),
        schema=ctx.schema_name,
        int_cols=("cs", "cf"),
        float_cols=("mn", "mx", "sm", "av"),
    )


@test_case(
    id="t2_f10_pg_mixed_nan_finite_aggs",
    tier=2,
    feature="F10",
    description="PG aggregate parity across finite, mixed finite+NaN, and all-NaN granules",
)
def t2_f10_pg_mixed_nan_finite_aggs(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_mix_nan")
    lname = ctx.lamina_name("mix_nan")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, f double precision);
        INSERT INTO {src}
        SELECT g,
          CASE
            WHEN g <= 8192 THEN (g % 10 + 1)::float8
            WHEN g <= 16384 THEN
              CASE WHEN g % 3 = 0 THEN 'NaN'::float8 WHEN g % 3 = 1 THEN -5.0 ELSE 42.0 END
            ELSE 'NaN'::float8
          END
        FROM generate_series(1, 20000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    for suffix in ("", " WHERE f > 0.0"):
        sql = f"SELECT count(*) AS cs, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname}{suffix}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cs", "cf"),
            float_cols=("mn", "mx", "sm", "av"),
        )


@test_case(
    id="t2_f10_pg_zero_vs_nan_pruning",
    tier=2,
    feature="F10",
    description="PG filter pruning parity distinguishing all-0.0 granule from all-NaN granule",
)
def t2_f10_pg_zero_vs_nan_pruning(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_0_nan")
    lname = ctx.lamina_name("zero_nan")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, f double precision);
        INSERT INTO {src}
        SELECT g, CASE WHEN g <= 8192 THEN 0.0::float8 ELSE 'NaN'::float8 END
        FROM generate_series(1, 16384) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    for pred in ("f <> 0.0", "f = 0.0", "f > -1.0", "f < 1.0", "f > 1.0"):
        sql = f"SELECT count(*) AS cs, count(f) AS cf, min(id) AS mn, max(id) AS mx FROM {lname} WHERE {pred}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cs", "cf", "mn", "mx"),
        )


@test_case(
    id="t2_f10_pg_all_null_f64_aggs",
    tier=2,
    feature="F10",
    description="PG 0-data-read aggregate parity on multi-granule all-NULL double precision column",
)
def t2_f10_pg_all_null_f64_aggs(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_null_f64")
    lname = ctx.lamina_name("null_f64")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, f double precision);
        INSERT INTO {src} SELECT g, NULL::float8 FROM generate_series(1, 10000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    sql = f"SELECT count(*) AS cs, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname}"
    with PostgresSession(ctx.cfg) as sess:
        sess.execute("SET lamina.sql_dialect = 'postgres';")
        oracle.assert_lamina_matches_oracle(
            sess,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cs", "cf"),
            float_cols=("mn", "mx", "sm", "av"),
        )


@test_case(
    id="t2_f10_pg_nan_null_inf_combined",
    tier=2,
    feature="F10",
    description="PG parity mixing NaN, NULL, -Infinity, +Infinity, -0.0, 0.0, and finite floats",
)
def t2_f10_pg_nan_null_inf_combined(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_f64_mix")
    lname = ctx.lamina_name("f64_mix")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, f double precision);
        INSERT INTO {src}
        SELECT g,
          CASE g % 7
            WHEN 0 THEN 'NaN'::float8
            WHEN 1 THEN NULL::float8
            WHEN 2 THEN '-Infinity'::float8
            WHEN 3 THEN 'Infinity'::float8
            WHEN 4 THEN -0.0::float8
            WHEN 5 THEN 0.0::float8
            ELSE 1.25::float8
          END
        FROM generate_series(1, 9000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    agg_sql = f"SELECT count(*) AS cs, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm FROM {lname}"
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        agg_sql,
        agg_sql.replace(lname, src),
        schema=ctx.schema_name,
        int_cols=("cs", "cf"),
        float_cols=("mn", "mx", "sm"),
    )
    for pred in (
        "f IS NULL",
        "f IS NOT NULL",
        "f > 0.0",
        "f < 0.0",
        "NOT (f = 0.0)",
        "NOT (f > 0.0)",
        "NOT (f < 0.0)",
        "NOT (f = 0.0 AND id > 4500)",
        "NOT (f = 0.0 OR id > 4500)",
        "NOT (f IS NULL)",
    ):
        sql = f"SELECT count(*) AS cs, count(f) AS cf FROM {lname} WHERE {pred}"
        prof = oracle.profile_lamina(ctx.cfg, sql, schema=ctx.schema_name)
        assert prof.get("engine") == "native_v2", prof
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cs", "cf"),
        )


# ===========================================================================
# F11: ColAggState::merge parallel reduction algebra (6 tests)
# ===========================================================================


@test_case(
    id="t2_f11_empty_identity_merge",
    tier=2,
    feature="F11",
    description="Verify ColAggState::new() is left and right identity for merge",
)
def t2_f11_empty_identity_merge(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

#[test]
fn empty_identity_merge() {
    let empty = ColAggState::new();
    let mut e2 = ColAggState::new();
    e2.merge(&empty);
    assert_eq!(e2, empty);

    let mut x = ColAggState::new();
    x.count = 42;
    x.sum_i128 = -123456;
    x.sum_char_len = 77;
    x.sum_f64 = 12.5;
    x.min_i64 = Some(i64::MIN);
    x.max_i64 = Some(-1);
    x.min_f64 = Some(-3.5);
    x.max_f64 = Some(9.25);
    x.min_str = Some(vec![]);
    x.max_str = Some(b"z".to_vec());

    let mut left = empty.clone();
    left.merge(&x);
    assert_eq!(left, x);

    let mut right = x.clone();
    right.merge(&empty);
    assert_eq!(right, x);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f11_neg_i64_i128_extremes",
    tier=2,
    feature="F11",
    description="Verify ColAggState::merge associativity and commutativity on i64::MIN/MAX and i128 sums",
)
def t2_f11_neg_i64_i128_extremes(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

#[test]
fn negative_i64_i128_extremes() {
    let mut a = ColAggState::new();
    a.count = 2;
    a.sum_i128 = (i64::MAX as i128) * 2;
    a.min_i64 = Some(i64::MAX);
    a.max_i64 = Some(i64::MAX);

    let mut b = ColAggState::new();
    b.count = 3;
    b.sum_i128 = i64::MAX as i128;
    b.min_i64 = Some(i64::MIN);
    b.max_i64 = Some(0);

    let mut c = ColAggState::new();
    c.count = 1;
    c.sum_i128 = -((i64::MAX as i128) * 3);
    c.min_i64 = Some(-10);
    c.max_i64 = Some(-5);

    let mut ab_c = a.clone();
    ab_c.merge(&b);
    ab_c.merge(&c);

    let mut bc = b.clone();
    bc.merge(&c);
    let mut a_bc = a.clone();
    a_bc.merge(&bc);

    assert_eq!(ab_c, a_bc);
    assert_eq!(ab_c.sum_i128, 0);
    assert_eq!(ab_c.min_i64, Some(i64::MIN));
    assert_eq!(ab_c.max_i64, Some(i64::MAX));

    let mut ba = b.clone();
    ba.merge(&a);
    let mut ab = a.clone();
    ab.merge(&b);
    assert_eq!(ab, ba);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f11_empty_str_min_max_merge",
    tier=2,
    feature="F11",
    description="Verify ColAggState::merge preserves empty byte string min_str vs 4-byte UTF-8 max_str",
)
def t2_f11_empty_str_min_max_merge(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

#[test]
fn empty_string_min_max_merge() {
    let mut a = ColAggState::new();
    a.count = 1;
    a.min_str = Some(vec![]);
    a.max_str = Some(vec![]);

    let mut b = ColAggState::new();
    b.count = 2;
    b.sum_char_len = 5;
    b.min_str = Some(b"a".to_vec());
    b.max_str = Some(b"\xF4\x8F\xBF\xBF".to_vec());

    let mut ab = a.clone();
    ab.merge(&b);
    let mut ba = b.clone();
    ba.merge(&a);

    assert_eq!(ab, ba);
    assert_eq!(ab.min_str.as_deref(), Some(b"".as_slice()));
    assert_eq!(ab.max_str.as_deref(), Some(b"\xF4\x8F\xBF\xBF".as_slice()));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f11_f64_extremes_signed_zero",
    tier=2,
    feature="F11",
    description="Verify ColAggState::merge on -inf, +inf, -0.0, +0.0, and None",
)
def t2_f11_f64_extremes_signed_zero(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

#[test]
fn f64_extremes_and_signed_zero_merge() {
    let mut a = ColAggState::new();
    a.count = 1;
    a.min_f64 = Some(f64::NEG_INFINITY);
    a.max_f64 = Some(-0.0);

    let mut b = ColAggState::new();
    b.count = 1;
    b.min_f64 = Some(0.0);
    b.max_f64 = Some(f64::INFINITY);

    let empty = ColAggState::new();
    let mut ab = a.clone();
    ab.merge(&b);
    ab.merge(&empty);

    let mut ba = b.clone();
    ba.merge(&a);
    assert_eq!(ab.min_f64, Some(f64::NEG_INFINITY));
    assert_eq!(ab.max_f64, Some(f64::INFINITY));
    assert_eq!(ba.min_f64, Some(f64::NEG_INFINITY));
    assert_eq!(ba.max_f64, Some(f64::INFINITY));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f11_pg_workers_1_vs_4_nulls",
    tier=2,
    feature="F11",
    description="PG parity under lamina.query_workers = 1 vs 4 across extremes, '', multibyte UTF-8, and NULLs",
)
def t2_f11_pg_workers_1_vs_4_nulls(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_workers")
    lname = ctx.lamina_name("wrk_1v4")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (
          id int,
          i16 smallint,
          i32 int,
          i64 bigint,
          s text,
          f double precision
        );
        INSERT INTO {src}
        SELECT g,
          CASE WHEN g % 5 = 0 THEN NULL WHEN g % 2 = 0 THEN -32768 ELSE 32767 END,
          CASE WHEN g % 7 = 0 THEN NULL WHEN g % 2 = 0 THEN -2147483648 ELSE 2147483647 END,
          CASE WHEN g % 9 = 0 THEN NULL ELSE (g::bigint - 20000) * 1000000000 END,
          CASE WHEN g % 6 = 0 THEN NULL WHEN g % 6 = 1 THEN '' ELSE '🚀_' || (g % 50)::text END,
          CASE WHEN g % 4 = 0 THEN NULL ELSE (g - 20000)::float8 * 0.25 END
        FROM generate_series(1, 40000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    sql = (
        f"SELECT count(*) AS cs, count(i16) AS c16, min(i16) AS mn16, max(i16) AS mx16, "
        f"min(i32) AS mn32, max(i32) AS mx32, min(i64) AS mn64, max(i64) AS mx64, "
        f"min(s) AS mns, max(s) AS mxs, min(f) AS mnf, max(f) AS mxf, sum(f) AS smf "
        f"FROM {lname} WHERE id > 100"
    )
    oracle_sql = sql.replace(lname, src)
    with ctx.open_session() as sess:
        for workers in (1, 4):
            sess.execute(f"SET lamina.query_workers = {workers};", check=True)
            oracle.assert_lamina_matches_oracle(
                sess,
                sql,
                oracle_sql,
                schema=ctx.schema_name,
                int_cols=("cs", "c16", "mn16", "mx16", "mn32", "mx32", "mn64", "mx64"),
                float_cols=("mnf", "mxf", "smf"),
                context=f"workers={workers}",
            )


@test_case(
    id="t2_f11_pg_count_star_vs_col_null",
    tier=2,
    feature="F11",
    description="PG parity for COUNT(*) vs COUNT(col) on all-NULL and sparse multi-granule columns",
)
def t2_f11_pg_count_star_vs_col_null(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_cnt_null")
    lname = ctx.lamina_name("cnt_null")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, n_i bigint, n_s text, s_i bigint);
        INSERT INTO {src}
        SELECT g,
          NULL::bigint,
          NULL::text,
          CASE WHEN g > 16384 THEN g::bigint ELSE NULL::bigint END
        FROM generate_series(1, 20000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    for where_clause in ("", " WHERE id >= 0"):
        sql = (
            f"SELECT count(*) AS cs, count(n_i) AS c_ni, count(n_s) AS c_ns, "
            f"count(s_i) AS c_si, min(n_i) AS mn_ni, max(n_s) AS mx_ns, sum(n_i) AS sm_ni "
            f"FROM {lname}{where_clause}"
        )
        oracle_sql = sql.replace(lname, src)
        with ctx.open_session() as sess:
            for workers in (1, 4):
                sess.execute(f"SET lamina.query_workers = {workers};", check=True)
                oracle.assert_lamina_matches_oracle(
                    sess,
                    sql,
                    oracle_sql,
                    schema=ctx.schema_name,
                    int_cols=("cs", "c_ni", "c_ns", "c_si"),
                    context=f"workers={workers}",
                )


# ===========================================================================
# F12: RLE / fast scans & from_utf8_unchecked UTF-8 safety (6 tests)
# ===========================================================================


@test_case(
    id="t2_f12_utf8_char_len_multibyte",
    tier=2,
    feature="F12",
    description="Verify utf8_char_len equals chars().count() for empty, ASCII, 2/3/4-byte, and mixed UTF-8",
)
def t2_f12_utf8_char_len_multibyte(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::utf8_char_len;

#[test]
fn utf8_char_len_multibyte_and_empty() {
    let cases = [
        "",
        "ascii_only_12345",
        "éñüø",
        "日本語テキスト",
        "🚀🔥💧🦀",
        "aé日🚀bñ本🔥",
    ];
    for s in cases {
        assert_eq!(utf8_char_len(s.as_bytes()), s.chars().count(), "s={s:?}");
    }
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f12_scan_nonempty_varint_edge",
    tier=2,
    feature="F12",
    description="Verify scan_nonempty_varint on all-empty, all-nonempty, >=128B/16KB varints, flags, and truncation",
)
def t2_f12_scan_nonempty_varint_edge(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{encode_varint_u32, scan_nonempty_varint};

fn build_varint_granule(flags: u8, lens: &[usize]) -> Vec<u8> {
    let mut buf = vec![flags];
    let mut total = 0usize;
    for &n in lens {
        encode_varint_u32(n as u32, &mut buf);
        total += n;
    }
    buf.resize(buf.len() + total, b'x');
    buf
}

#[test]
fn scan_nonempty_varint_edges() {
    // 1. All empty (100 rows)
    let g_empty = build_varint_granule(2, &vec![0usize; 100]);
    let mut out = Vec::new();
    assert!(scan_nonempty_varint(&g_empty, 100, &mut out));
    assert!(out.is_empty());

    // 2. All nonempty with 1B, 2B (>=128), and 3B (>=16384) varints
    let lens: Vec<usize> = (0..100)
        .map(|i| if i == 50 { 16384 } else if i % 2 == 0 { 128 } else { 3 })
        .collect();
    let g_nonempty = build_varint_granule(2, &lens);
    out.clear();
    assert!(scan_nonempty_varint(&g_nonempty, 100, &mut out));
    assert_eq!(out, (0..100u16).collect::<Vec<_>>());

    // 3. Alternating empty/nonempty
    let alt_lens: Vec<usize> = (0..10).map(|i| if i % 2 == 0 { 0 } else { 130 }).collect();
    let g_alt = build_varint_granule(2, &alt_lens);
    out.clear();
    assert!(scan_nonempty_varint(&g_alt, 10, &mut out));
    assert_eq!(out, vec![1, 3, 5, 7, 9]);

    // 4. Flags with has_nulls=1 or non-varint=0 must return false
    assert!(!scan_nonempty_varint(&build_varint_granule(3, &[1]), 1, &mut out));
    assert!(!scan_nonempty_varint(&build_varint_granule(0, &[1]), 1, &mut out));

    // 5. Truncated payload rolls back out to start_len
    let mut sentinel = vec![999u16];
    let mut trunc = g_alt.clone();
    trunc.pop();
    assert!(!scan_nonempty_varint(&trunc, 10, &mut sentinel));
    assert_eq!(sentinel, vec![999u16]);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f12_empty_run16_boundary_span",
    tier=2,
    feature="F12",
    description="Verify EmptyRun16 alternating non-collapse vs 8192-boundary identical extreme-key collapse",
)
def t2_f12_empty_run16_boundary_span(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::{push_empty_run16, EmptyRun16};

#[test]
fn empty_run16_alternating_vs_boundary_spanning() {
    let mut alt_runs = Vec::new();
    let mut prev = None;
    for i in 0..10 {
        push_empty_run16(&mut prev, (i % 2) as i64, i, |r| alt_runs.push(r));
    }
    if let Some(last) = prev {
        alt_runs.push(last);
    }
    assert_eq!(alt_runs.len(), 10);
    assert!(alt_runs.iter().all(|r| r.cnt == 1));

    let mut runs = Vec::new();
    let mut prev2 = None;
    for _ in 0..8193 {
        push_empty_run16(&mut prev2, i64::MIN, i32::MIN, |r| runs.push(r));
    }
    for _ in 0..5 {
        push_empty_run16(&mut prev2, i64::MAX, i32::MAX, |r| runs.push(r));
    }
    if let Some(last) = prev2 {
        runs.push(last);
    }
    assert_eq!(
        runs,
        vec![
            EmptyRun16 { k0: i64::MIN, k1: i32::MIN, cnt: 8193 },
            EmptyRun16 { k0: i64::MAX, k1: i32::MAX, cnt: 5 },
        ]
    );
    assert_eq!(runs.iter().map(|r| r.cnt as usize).sum::<usize>(), 8198);
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f12_pg_group_by_8191_8192_8193",
    tier=2,
    feature="F12",
    description="PG GROUP BY (k0, EXTRACT(MINUTE FROM ts), s) parity at 8191/8192/8193/16385 rows",
)
def t2_f12_pg_group_by_8191_8192_8193(ctx: VerusTestContext) -> None:
    for n_rows in (8191, 8192, 8193, 16385):
        src = ctx.qname(f"src_gb_{n_rows}")
        lname = ctx.lamina_name(f"gb_{n_rows}")
        ctx.exec_sql(
            f"""
            CREATE TABLE {src} (k0 bigint, ts timestamp, s text);
            INSERT INTO {src}
            SELECT
              (g / 4096)::bigint,
              TIMESTAMP '2026-01-01 00:00:00' + ((g % 3) || ' minutes')::interval,
              CASE WHEN g BETWEEN 8185 AND 8200 THEN '' ELSE 'v_' || (g % 5)::text END
            FROM generate_series(1, {n_rows}) AS g;
            SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
            """
        )
        for sql in (
            f"SELECT k0, EXTRACT(MINUTE FROM ts) AS m, s, count(*) AS cnt FROM {lname} GROUP BY k0, EXTRACT(MINUTE FROM ts), s",
            f"SELECT k0, s, count(*) AS cnt FROM {lname} WHERE s <> '' GROUP BY k0, s",
        ):
            oracle.assert_lamina_matches_oracle(
                ctx.cfg,
                sql,
                sql.replace(lname, src),
                schema=ctx.schema_name,
                int_cols=("k0", "cnt"),
                context=f"n_rows={n_rows}",
            )

    # Constant (k0, minute) stretch of '' rows spanning row 8191 -> 8192 across granule boundary
    src_span = ctx.qname("src_gb_rle_span")
    lname_span = ctx.lamina_name("gb_rle_span")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_span} (k0 bigint, ts timestamp, s text);
        INSERT INTO {src_span}
        SELECT
          CASE WHEN g BETWEEN 8000 AND 8400 THEN 7::bigint ELSE (g / 4096)::bigint END,
          CASE
            WHEN g BETWEEN 8000 AND 8400 THEN TIMESTAMP '2026-01-01 00:05:00'
            ELSE TIMESTAMP '2026-01-01 00:00:00' + ((g % 3) || ' minutes')::interval
          END,
          CASE WHEN g BETWEEN 8000 AND 8400 THEN '' ELSE 'v_' || (g % 5)::text END
        FROM generate_series(1, 16385) AS g;
        SELECT lamina.convert_table({sql_literal(src_span)}::regclass, {sql_literal(lname_span)});
        """
    )
    span_sql = (
        f"SELECT k0, EXTRACT(MINUTE FROM ts) AS m, s, count(*) AS cnt "
        f"FROM {lname_span} GROUP BY k0, EXTRACT(MINUTE FROM ts), s"
    )
    prof = oracle.profile_lamina(ctx.cfg, span_sql, schema=ctx.schema_name)
    assert prof.get("engine") == "native_v2", prof
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        span_sql,
        span_sql.replace(lname_span, src_span),
        schema=ctx.schema_name,
        int_cols=("k0", "cnt"),
        context="rle_empty_span_8191_8192",
    )


@test_case(
    id="t2_f12_pg_regexp_replace_utf8",
    tier=2,
    feature="F12",
    description="PG REGEXP_REPLACE GROUP BY parity on multibyte UTF-8, capture groups, and zero-width matches",
)
def t2_f12_pg_regexp_replace_utf8(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_rx")
    lname = ctx.lamina_name("rx_utf8")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src} VALUES
          (1, 'https://www.例え.jp/パス'),
          (2, '🚀:alpha:1'),
          (3, '🚀:beta:2'),
          (4, 'no_colon_ñ'),
          (5, ''),
          (6, NULL);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    queries = (
        f"SELECT REGEXP_REPLACE(s, '^([^:]+):(.*)$', '\\1') AS grp, count(*) AS cnt FROM {lname} GROUP BY grp",
        f"SELECT REGEXP_REPLACE(s, '^', 'pfx_') AS grp, count(*) AS cnt FROM {lname} GROUP BY grp",
        f"SELECT REGEXP_REPLACE(s, 'a*', '') AS grp, count(*) AS cnt FROM {lname} GROUP BY grp",
    )
    for sql in queries:
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt",),
        )


@test_case(
    id="t2_f12_pg_avg_len_octet_nonempty",
    tier=2,
    feature="F12",
    description="PG Plain+.lbin AVG(LENGTH(s)) and AVG(OCTET_LENGTH(s)) parity with '' and >=128B UTF-8",
)
def t2_f12_pg_avg_len_octet_nonempty(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_lbin")
    lname = ctx.lamina_name("lbin_len")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, s text);
        INSERT INTO {src}
        SELECT g,
          CASE
            WHEN g % 100 = 0 THEN ''
            WHEN g % 100 = 1 THEN repeat('a', 130) || '_' || g::text
            WHEN g % 100 = 2 THEN '日本語🚀_' || lpad(g::text, 16, '0')
            ELSE 'row_' || lpad(g::text, 20, '0') || '_éñ'
          END
        FROM generate_series(1, 70000) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    parts = helpers.get_parts(ctx.cfg, lname)
    assert len(parts) >= 1
    pinfo = helpers.inspect_part_dir(helpers.resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert any(fname.endswith(".lbin") for fname in pinfo["file_sizes"]), pinfo["file_sizes"]

    for where_clause in ("WHERE s <> ''", "WHERE s = ''"):
        sql = f"SELECT avg(length(s)) AS avg_ch, avg(octet_length(s)) AS avg_oct, count(*) AS cnt FROM {lname} {where_clause}"
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sql,
            sql.replace(lname, src),
            schema=ctx.schema_name,
            int_cols=("cnt",),
            float_cols=("avg_ch", "avg_oct"),
        )


# ===========================================================================
# F13: Reconciliation & transactional part-lifecycle protocol (6 tests)
# ===========================================================================


@test_case(
    id="t2_f13_invalid_dest_table_name",
    tier=2,
    feature="F13",
    description="Reject empty, digit-start, uppercase, punctuation, and >63B destination names cleanly",
)
def t2_f13_invalid_dest_table_name(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_bad_dest")
    ctx.exec_sql(f"CREATE TABLE {src} (id int); INSERT INTO {src} VALUES (1);")
    before = ctx.exec_sql("SELECT count(*) FROM lamina.tables;").stdout.strip()

    for bad_name in ("", "1bad", "BadUpper", "bad;drop", "a" * 64):
        _assert_sql_error(
            ctx,
            f"SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(bad_name)});",
        )
        _assert_sql_error(
            ctx,
            f"SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(bad_name)}, ARRAY['id']);",
        )

    after = ctx.exec_sql("SELECT count(*) FROM lamina.tables;").stdout.strip()
    assert before == after, f"lamina.tables changed: {before} -> {after}"
    assert helpers.list_source_triggers(ctx.cfg, src) == []


@test_case(
    id="t2_f13_duplicate_lamina_name",
    tier=2,
    feature="F13",
    description="Reject duplicate lamina destination table names while preserving original catalog and parts",
)
def t2_f13_duplicate_lamina_name(ctx: VerusTestContext) -> None:
    src1 = ctx.qname("src_dup1")
    src2 = ctx.qname("src_dup2")
    lname = ctx.lamina_name("dup_tbl")
    tmp = ctx.make_tmp_dir("dup_pq")
    pq_path = helpers.write_parquet_file(tmp / "dup.parquet", [("id", "i32", [99])])

    ctx.exec_sql(
        f"""
        CREATE TABLE {src1} (id int);
        INSERT INTO {src1} VALUES (1), (2), (3);
        CREATE TABLE {src2} (id int);
        INSERT INTO {src2} VALUES (10);
        SELECT lamina.convert_table({sql_literal(src1)}::regclass, {sql_literal(lname)});
        """
    )
    meta_before = helpers.get_table_meta(ctx.cfg, lname)
    assert meta_before is not None
    parts_before = helpers.list_on_disk_part_ids(ctx.cfg, meta_before["id"])

    _assert_sql_error(
        ctx,
        f"SELECT lamina.convert_table({sql_literal(src2)}::regclass, {sql_literal(lname)});",
    )
    _assert_sql_error(
        ctx,
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)}, NULL, NULL);",
    )

    meta_after = helpers.get_table_meta(ctx.cfg, lname)
    assert meta_after == meta_before
    assert helpers.list_on_disk_part_ids(ctx.cfg, meta_before["id"]) == parts_before
    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {lname}") == [{"n": 3}]


@test_case(
    id="t2_f13_append_schema_mismatch",
    tier=2,
    feature="F13",
    description="Reject append_table on column count, order, type, name, or cleanup mismatch without dropping source",
)
def t2_f13_append_schema_mismatch(ctx: VerusTestContext) -> None:
    base = ctx.qname("app_base")
    s_cnt = ctx.qname("app_bad_cnt")
    s_ord = ctx.qname("app_bad_ord")
    s_typ = ctx.qname("app_bad_typ")
    s_nam = ctx.qname("app_bad_nam")
    s_ok = ctx.qname("app_ok")
    lname = ctx.lamina_name("app_tgt")

    ctx.exec_sql(
        f"""
        CREATE TABLE {base} (id int, tag text);
        INSERT INTO {base} VALUES (1, 'a');
        SELECT lamina.convert_table({sql_literal(base)}::regclass, {sql_literal(lname)});

        CREATE TABLE {s_cnt} (id int);
        INSERT INTO {s_cnt} VALUES (2);
        CREATE TABLE {s_ord} (tag text, id int);
        INSERT INTO {s_ord} VALUES ('b', 2);
        CREATE TABLE {s_typ} (id bigint, tag text);
        INSERT INTO {s_typ} VALUES (2, 'b');
        CREATE TABLE {s_nam} (id int, label text);
        INSERT INTO {s_nam} VALUES (2, 'b');
        CREATE TABLE {s_ok} (id int, tag text);
        INSERT INTO {s_ok} VALUES (2, 'b');
        """
    )
    parts_before = helpers.get_parts(ctx.cfg, lname)
    for bad_src, cleanup in (
        (s_cnt, "drop"),
        (s_ord, "drop"),
        (s_typ, "drop"),
        (s_nam, "drop"),
        (s_ok, "bogus"),
    ):
        _assert_sql_error(
            ctx,
            f"SELECT lamina.append_table({sql_literal(bad_src)}::regclass, {sql_literal(lname)}, {sql_literal(cleanup)});",
        )
        # Source heap table must still exist even when cleanup='drop' failed
        cnt = ctx.exec_sql(f"SELECT count(*) FROM {bad_src};").stdout.strip()
        assert cnt == "1", f"Source {bad_src} was unexpectedly altered: cnt={cnt}"

    assert helpers.get_parts(ctx.cfg, lname) == parts_before
    meta_after = helpers.get_table_meta(ctx.cfg, lname)
    assert meta_after is not None and meta_after["row_count"] == 1


@test_case(
    id="t2_f13_compact_reconcile_errors",
    tier=2,
    feature="F13",
    description="compact_table/reconcile_table/flush_table reject nonexistent and unlinked parquet tables cleanly",
)
def t2_f13_compact_reconcile_errors(ctx: VerusTestContext) -> None:
    for fn in ("compact_table", "reconcile_table", "flush_table"):
        _assert_sql_error(
            ctx,
            f"SELECT lamina.{fn}('no_such_lamina_tbl_m3');",
        )

    tmp = ctx.make_tmp_dir("unlinked_pq")
    pq_path = helpers.write_parquet_file(tmp / "u.parquet", [("id", "i32", [10, 20])])
    lname = ctx.lamina_name("unlinked")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)}, NULL, NULL);"
    )
    parts_before = helpers.get_parts(ctx.cfg, lname)
    _assert_sql_error(ctx, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    # PR #13 supports part-merge compaction on unlinked Parquet tables
    res = ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(lname)});")
    assert int(res.stdout.strip()) == 2
    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS n FROM {lname}") == [{"n": 2}]


@test_case(
    id="t2_f13_truncate_reconcile_zero",
    tier=2,
    feature="F13",
    description="TRUNCATE trigger sets needs_rebuild and reconcile_table yields 0 rows with monotonic next_part_id",
)
def t2_f13_truncate_reconcile_zero(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_trunc")
    lname = ctx.lamina_name("trunc_0")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id int, v text);
        INSERT INTO {src} SELECT g, 'r' || g::text FROM generate_series(1, 100) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    sync_before = helpers.get_sync_state(ctx.cfg, lname)
    assert sync_before is not None
    old_next_pid = sync_before["next_part_id"]

    ctx.exec_sql(f"TRUNCATE TABLE {src};")
    sync_mid = helpers.get_sync_state(ctx.cfg, lname)
    assert sync_mid is not None and sync_mid["needs_rebuild"] is True, sync_mid

    rec_res = ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert int(rec_res.stdout.strip()) == 0, rec_res.stdout

    meta_zero = helpers.get_table_meta(ctx.cfg, lname)
    assert meta_zero is not None and meta_zero["row_count"] == 0, meta_zero
    assert helpers.get_parts(ctx.cfg, lname) == []
    sync_zero = helpers.get_sync_state(ctx.cfg, lname)
    assert sync_zero is not None and sync_zero["needs_rebuild"] is False, sync_zero
    assert sync_zero["next_part_id"] >= old_next_pid

    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS c FROM {lname}") == [{"c": 0}]

    ctx.exec_sql(f"INSERT INTO {src} SELECT g, 'new' FROM generate_series(1, 5) AS g;")
    rec_res2 = ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert int(rec_res2.stdout.strip()) == 5, rec_res2.stdout
    parts_after = helpers.get_parts(ctx.cfg, lname)
    assert len(parts_after) == 1
    assert parts_after[0]["part_id"] >= old_next_pid
    assert oracle.query_lamina(ctx.cfg, f"SELECT count(*) AS c FROM {lname}") == [{"c": 5}]


@test_case(
    id="t2_f13_tx_protocol_pure_edges",
    tier=2,
    feature="F13",
    description="Exercise TxProtocolState, allocate_part_id, next_part_id_floor, and decide_* edge cases",
)
def t2_f13_tx_protocol_pure_edges(ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::tx_protocol::{
    decide_orphan_action, decide_publish, decide_reconcile_action, decide_trigger_insert_action,
    next_part_id_floor, OrphanAction, ReconcileAction, ReconcileOutcome, TriggerInsertAction,
    TxProtocolState,
};

#[test]
fn tx_protocol_pure_edge_cases() {
    let mut tx = TxProtocolState::initial();
    assert_eq!(tx.next_part_id, 0);
    assert_eq!(tx.committed_rows, 0);
    assert_eq!(tx.delta_rows, 0);
    assert!(!tx.needs_rebuild);

    assert_eq!(tx.allocate_part_id(), 0);
    assert_eq!(tx.allocate_part_id(), 1);
    assert_eq!(tx.next_part_id, 2);

    assert_eq!(next_part_id_floor(-5, -1), 0);
    assert_eq!(next_part_id_floor(3, 10), 10);
    assert_eq!(next_part_id_floor(12, 10), 12);

    assert_eq!(decide_reconcile_action(false, false, 0, 0, true, 8), ReconcileAction::NoOp);
    assert_eq!(decide_reconcile_action(false, false, -1, 5, true, 8), ReconcileAction::NoOp);
    assert_eq!(decide_reconcile_action(false, false, 5, 7, true, 8), ReconcileAction::IncrementalFlush);
    assert_eq!(decide_reconcile_action(false, false, 5, 8, false, 8), ReconcileAction::IncrementalFlush);
    assert_eq!(decide_reconcile_action(false, false, 5, 8, true, 8), ReconcileAction::FullRebuild);
    assert_eq!(decide_reconcile_action(false, true, 0, 0, true, 8), ReconcileAction::FullRebuild);
    assert_eq!(decide_reconcile_action(true, false, 0, 0, false, 8), ReconcileAction::FullRebuild);

    assert_eq!(decide_orphan_action(false, false), OrphanAction::Proceed);
    assert_eq!(decide_orphan_action(false, true), OrphanAction::Proceed);
    assert_eq!(decide_orphan_action(true, false), OrphanAction::RemoveOrphanThenProceed);
    assert_eq!(decide_orphan_action(true, true), OrphanAction::RefuseOverwriteLivePart);
    assert_eq!(decide_publish(true, false), OrphanAction::RemoveOrphanThenProceed);

    assert_eq!(decide_trigger_insert_action(true), TriggerInsertAction::MarkDirtyOnly);
    assert_eq!(decide_trigger_insert_action(false), TriggerInsertAction::BufferDeltaAndIncrement);

    assert_eq!(ReconcileOutcome::UpToDate(42).row_count(), Some(42));
    assert_eq!(ReconcileOutcome::SkippedLocked.row_count(), None);
    assert_eq!(ReconcileOutcome::Flushed { added: 3, total: 10 }.row_count(), Some(10));
    assert_eq!(ReconcileOutcome::Rebuilt { total: 7 }.row_count(), Some(7));
}
"""
    helpers.run_lamina_core_consumer_test(ctx.test_id, rust_src)


@test_case(
    id="t2_f02_pg_group_by_count_distinct_all_null",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-2 regression: GROUP BY COUNT(DISTINCT) preserves groups whose distinct column values are 100% NULL",
)
def t2_f02_pg_group_by_count_distinct_all_null(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_dist_null")
    lname = ctx.lamina_name("dist_null")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (k integer, s text, d bigint);
        INSERT INTO {src} VALUES
          (1, 'ok', 10),
          (1, 'ok', 10),
          (1, 'ok', NULL),
          (2, 'all_null', NULL),
          (2, 'all_null', NULL),
          (3, NULL, NULL),
          (4, '', NULL),
          (5, 'mixed', 20),
          (5, 'mixed', 30);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )
    queries = (
        (
            f"SELECT k, count(DISTINCT d) AS cd FROM {lname} GROUP BY k ORDER BY k ASC",
            ("k", "cd"),
        ),
        (
            f"SELECT k, count(DISTINCT d) AS cd, count(*) AS cnt, sum(d) AS sd FROM {lname} GROUP BY k ORDER BY k ASC",
            ("k", "cd", "cnt", "sd"),
        ),
        (
            f"SELECT s, count(DISTINCT d) AS cd FROM {lname} GROUP BY s ORDER BY s ASC NULLS LAST",
            ("cd",),
        ),
        (
            f"SELECT s, count(DISTINCT d) AS cd FROM {lname} WHERE s <> '' GROUP BY s ORDER BY s ASC",
            ("cd",),
        ),
        (
            f"SELECT s, count(DISTINCT d) AS cd FROM {lname} GROUP BY s ORDER BY cd DESC, s ASC NULLS LAST LIMIT 10",
            ("cd",),
        ),
    )
    with ctx.open_session() as sess:
        for workers in (1, 4):
            sess.execute(f"SET lamina.query_workers = {workers};", check=True)
            for sql, int_cols in queries:
                oracle.assert_lamina_matches_oracle(
                    sess,
                    sql,
                    sql.replace(lname, src),
                    schema=ctx.schema_name,
                    ordered=True,
                    int_cols=int_cols,
                    context=f"workers={workers} sql={sql}",
                )


@test_case(
    id="t2_f02_pg_sum_overflow_and_col_add_const",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-3/BUG-4 regression: GROUP BY SUM(bigint)/SUM(b+1)/InlineNumAcc overflow errors & ColAddConst widening",
)
def t2_f02_pg_sum_overflow_and_col_add_const(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_ovf")
    lname = ctx.lamina_name("ovf")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (
          k16 smallint,
          k32 integer,
          b bigint,
          small_ok smallint
        );
        INSERT INTO {src} VALUES
          (32767, 10, 9000000000000000000, 5),
          (32767, 10, 9000000000000000000, 7),
          (10, 2147483647, 9223372036854775807, 3),
          (10, 10, 100, 2);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )

    # 1. GROUP BY SUM(bigint) overflow must error cleanly instead of wrapping silently
    for q in (
        f"SELECT k32, sum(b) AS sb FROM {lname} GROUP BY k32 ORDER BY k32",
        f"SELECT k16, k32, count(*) AS cnt, sum(b) AS sb FROM {lname} GROUP BY k16, k32",
        f"SELECT k32, sum(b + 1) AS sb FROM {lname} GROUP BY k32",
        f"SELECT sum(b + 1) AS sb FROM {lname}",
        f"SELECT b + 1 AS kp, count(*) AS cnt FROM {lname} GROUP BY b + 1",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(q)});")

    # 2. AVG(bigint) with intermediate sum > i64::MAX must succeed and match PG oracle
    avg_q = f"SELECT k16, avg(b) AS ab, count(*) AS cnt FROM {lname} GROUP BY k16 ORDER BY k16 ASC"
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        avg_q,
        avg_q.replace(lname, src),
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k16", "cnt"),
        float_cols=("ab",),
    )

    # 3. GROUP BY k16 + 1 widens smallint + int4 -> int4 (32767 + 1 == 32768, not -32768!)
    src_k16 = ctx.qname("src_k16")
    lname_k16 = ctx.lamina_name("k16_widen")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_k16} (k16 smallint, v integer);
        INSERT INTO {src_k16} VALUES (32767, 1), (32767, 2), (10, 3);
        SELECT lamina.convert_table({sql_literal(src_k16)}::regclass, {sql_literal(lname_k16)});
        """
    )
    for k16_sql in (
        f"SELECT k16 + 1 AS kp, count(*) AS cnt FROM {lname_k16} GROUP BY k16 + 1 ORDER BY kp ASC",
        f"SELECT k16 + 1 AS kp, sum(v) AS sv FROM {lname_k16} GROUP BY k16 + 1 ORDER BY kp ASC",
        f"SELECT k16 + 1 AS kp, v, count(*) AS cnt FROM {lname_k16} GROUP BY k16 + 1, v ORDER BY kp ASC, v ASC",
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            k16_sql,
            k16_sql.replace(lname_k16, src_k16),
            schema=ctx.schema_name,
            ordered=True,
            int_cols=("kp",),
        )


@test_case(
    id="t2_f02_pg_date_ts_literal_and_float8_overflow_and_parquet_strict",
    tier=2,
    feature="F2",
    related_features=("F10", "F13"),
    description="BUG-5/BUG-6 regression: invalid Date32/TsMicro literals, fractional ts rounding, SUM(float8) overflow, strict Parquet casts",
)
def t2_f02_pg_date_ts_literal_and_float8_overflow_and_parquet_strict(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_dt_f8")
    lname = ctx.lamina_name("dt_f8")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, d date, ts timestamp, f double precision);
        INSERT INTO {src} VALUES
          (1, '2025-03-02', '2025-01-02 01:00:00', 1e308::float8),
          (2, '2024-02-29', '2025-01-01 00:00:00.123456', 1e308::float8),
          (3, '2025-01-01', '2025-01-01 00:00:00.123457', 'Infinity'::float8);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )

    # Invalid calendar / time literals must fail instead of silently wrapping
    for bad_q in (
        f"SELECT id FROM {lname} WHERE d = '2025-02-30'",
        f"SELECT id FROM {lname} WHERE d = '2025-02-29'",
        f"SELECT id FROM {lname} WHERE ts = '2025-01-01 25:00:00'",
        f"SELECT sum(f) AS sf FROM {lname} WHERE id <= 2",
        f"SELECT id / 2 AS grp, sum(f) AS sf FROM {lname} WHERE id <= 2 GROUP BY grp",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(bad_q)});")

    # 7-digit fractional timestamp rounds half-up (.1234567 -> .123457) matching PG
    for good_q in (
        f"SELECT id FROM {lname} WHERE ts = '2025-01-01 00:00:00.1234567' ORDER BY id ASC",
        f"SELECT id FROM {lname} WHERE d = '2024-02-29' ORDER BY id ASC",
        f"SELECT sum(f) AS sf FROM {lname} WHERE id >= 2",
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            good_q,
            good_q.replace(lname, src),
            schema=ctx.schema_name,
            ordered=True,
        )

    # BUG-6: strict Parquet cast rejects Int64(40000) -> smallint instead of silent NULL
    tmp = ctx.make_tmp_dir("strict_pq")
    pq_path = helpers.write_parquet_file(
        tmp / "ovf.parquet",
        [("small_raw", "i64", [100, 40_000])],
    )
    tmpl = ctx.qname("tmpl_strict")
    ctx.exec_sql(f"CREATE TABLE {tmpl} (small_raw smallint);")
    bad_lname = ctx.lamina_name("pq_strict_fail")
    _assert_sql_error(
        ctx,
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(bad_lname)}, NULL, {sql_literal(tmpl)}::regclass);",
    )


@test_case(
    id="t2_f12_pg_having_avglen_limit0_empty_offset",
    tier=2,
    feature="F12",
    related_features=("F2", "F11"),
    description="CG-4 coverage: run_i32_avg_len_count HAVING>=10000, run_u128_radix_inline_num_16, LIMIT 0, OFFSET > n, and 0-row tables",
)
def t2_f12_pg_having_avglen_limit0_empty_offset(ctx: VerusTestContext) -> None:
    # 1. Empty 0-row table parity across ScanSelect, UngroupedAgg, and GroupBy
    src_empty = ctx.qname("src_empty")
    lname_empty = ctx.lamina_name("empty_tbl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_empty} (k integer, v bigint, s text);
        SELECT lamina.convert_table({sql_literal(src_empty)}::regclass, {sql_literal(lname_empty)});
        """
    )
    with PostgresSession(ctx.cfg) as sess:
        sess.execute("SET lamina.sql_dialect = 'postgres';")
        for eq in (
            f"SELECT k, v, s FROM {lname_empty}",
            f"SELECT count(*) AS cs, count(v) AS cv, sum(v) AS sv, min(v) AS mnv FROM {lname_empty}",
            f"SELECT k, count(*) AS cnt FROM {lname_empty} GROUP BY k",
        ):
            oracle.assert_lamina_matches_oracle(
                sess,
                eq,
                eq.replace(lname_empty, src_empty),
                schema=ctx.schema_name,
                ordered=False,
            )

    # 2. run_i32_avg_len_count HAVING COUNT(*) >= 10000 + run_u128_radix_inline_num_16 + LIMIT 0 + OFFSET > n
    src_big = ctx.qname("src_cg4")
    lname_big = ctx.lamina_name("cg4_tbl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_big} (k0 bigint, k1 integer, a0 smallint, a1 smallint, u text);
        INSERT INTO {src_big}
        SELECT
          (g % 4)::bigint,
          CASE WHEN g <= 10500 THEN 1 ELSE (g % 5) + 2 END,
          (g % 50)::smallint,
          (g % 25)::smallint,
          CASE WHEN g % 3 = 0 THEN '' ELSE 'https://example.com/' || (g % 10)::text END
        FROM generate_series(1, 12000) AS g;
        SELECT lamina.convert_table({sql_literal(src_big)}::regclass, {sql_literal(lname_big)});
        """
    )
    for q, ordered, int_cols, float_cols in (
        (
            f"SELECT k1, avg(length(u)) AS al, count(*) AS cnt FROM {lname_big} WHERE u <> '' GROUP BY k1 HAVING count(*) >= 10000 ORDER BY k1 ASC",
            True,
            ("k1", "cnt"),
            ("al",),
        ),
        (
            f"SELECT k1, avg(octet_length(u)) AS ao, count(*) AS cnt FROM {lname_big} GROUP BY k1 HAVING count(*) > 10000 ORDER BY k1 ASC",
            True,
            ("k1", "cnt"),
            ("ao",),
        ),
        (
            f"SELECT k0, k1, count(*) AS cnt, sum(a0) AS sa0, sum(a1) AS sa1 FROM {lname_big} GROUP BY k0, k1 ORDER BY k0 ASC, k1 ASC",
            True,
            ("k0", "k1", "cnt", "sa0", "sa1"),
            (),
        ),
        (
            f"SELECT k0, k1 FROM {lname_big} ORDER BY k0 ASC LIMIT 0",
            True,
            ("k0", "k1"),
            (),
        ),
        (
            f"SELECT k0, count(*) AS cnt FROM {lname_big} GROUP BY k0 ORDER BY k0 ASC LIMIT 0",
            True,
            ("k0", "cnt"),
            (),
        ),
        (
            f"SELECT k0, k1 FROM {lname_big} ORDER BY k0 ASC, k1 ASC LIMIT 5 OFFSET 50000",
            True,
            ("k0", "k1"),
            (),
        ),
        (
            f"SELECT k0, count(*) AS cnt FROM {lname_big} GROUP BY k0 ORDER BY k0 ASC OFFSET 100",
            True,
            ("k0", "cnt"),
            (),
        ),
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            q,
            q.replace(lname_big, src_big),
            schema=ctx.schema_name,
            ordered=ordered,
            int_cols=int_cols,
            float_cols=float_cols,
            context=q,
        )


@test_case(
    id="t2_f02_pg_huge_limit_having_typed_string_ts_half_even_avg_name",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-I2-1/2/3/5/6 regression: huge LIMIT Top-K, HAVING FILTER/OVER rejection, TypedString type check, half-to-even ts, AvgCol add_const disambiguation",
)
def t2_f02_pg_huge_limit_having_typed_string_ts_half_even_avg_name(
    ctx: VerusTestContext,
) -> None:
    src = ctx.qname("src_i2")
    lname = ctx.lamina_name("i2_tbl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (
          id integer,
          k16 smallint,
          k32 integer,
          s text,
          d date,
          ts timestamp
        );
        INSERT INTO {src}
        SELECT
          g,
          (g % 5)::smallint,
          g,
          CASE WHEN g = 5 THEN '123' ELSE 's_' || (g % 200)::text END,
          DATE '2025-01-01' + (g % 10),
          CASE
            WHEN g = 1 THEN TIMESTAMP '2025-01-01 00:00:00.000000'
            WHEN g = 2 THEN TIMESTAMP '2025-01-01 00:00:00.000001'
            WHEN g = 3 THEN TIMESTAMP '2025-01-01 00:00:00.000002'
            ELSE TIMESTAMP '2025-01-02 00:00:00' + (g || ' seconds')::interval
          END
        FROM generate_series(1, 10005) AS g;
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )

    # BUG-I2-1: Huge LIMIT across Top-K GROUP BY runners must match PG without capacity overflow
    for q, int_cols in (
        (
            f"SELECT s, COUNT(*) AS c FROM {lname} GROUP BY s ORDER BY c DESC LIMIT 9223372036854775807",
            ("c",),
        ),
        (
            f"SELECT k32, COUNT(*) AS c FROM {lname} GROUP BY k32 ORDER BY c DESC LIMIT 10000",
            ("k32", "c"),
        ),
        (
            f"SELECT k16, s, COUNT(*) AS c FROM {lname} GROUP BY k16, s ORDER BY c DESC LIMIT 10000",
            ("k16", "c"),
        ),
        (
            f"SELECT k16, k32, COUNT(*) AS c FROM {lname} GROUP BY k16, k32 ORDER BY c DESC LIMIT 10000",
            ("k16", "k32", "c"),
        ),
    ):
        # Ties on c=1 can vary across hash tables; compare row count and exact multiset/agg for k32/s
        l_rows = oracle.query_lamina(ctx.cfg, q, schema=ctx.schema_name)
        p_rows = oracle.query_pg_oracle(ctx.cfg, q.replace(lname, src), schema=ctx.schema_name)
        assert len(l_rows) == len(p_rows), f"{q}: len {len(l_rows)} != {len(p_rows)}"
        if "s, COUNT(*)" in q:
            oracle.assert_lamina_matches_oracle(
                ctx.cfg,
                f"SELECT s, COUNT(*) AS c FROM {lname} GROUP BY s ORDER BY c DESC, s ASC LIMIT 10000",
                f"SELECT s, COUNT(*) AS c FROM {src} GROUP BY s ORDER BY c DESC, s ASC LIMIT 10000",
                schema=ctx.schema_name,
                ordered=True,
                int_cols=int_cols,
            )
    # Explicit LIMIT > 10,000 must error cleanly (PR #13 output cap) instead of OOMing when output > 10,000 rows
    _assert_sql_error(
        ctx,
        f"SELECT * FROM lamina.query({sql_literal(f'SELECT k32, COUNT(*) AS c FROM {lname} GROUP BY k32 ORDER BY c DESC LIMIT 9223372036854775807')});",
    )

    # BUG-I2-2 & BUG-I2-3: unsupported HAVING FILTER/OVER & ill-typed TypedString must error cleanly
    for bad_q in (
        f"SELECT k16, COUNT(*) AS c FROM {lname} GROUP BY k16 HAVING COUNT(*) FILTER (WHERE id > 100000) > 0 ORDER BY k16",
        f"SELECT k16, COUNT(*) AS c FROM {lname} GROUP BY k16 HAVING COUNT(*) OVER () > 0 ORDER BY k16",
        f"SELECT id FROM {lname} WHERE s = INTEGER '123'",
        f"SELECT id FROM {lname} WHERE s = DATE '2025-01-01'",
        f"SELECT id FROM {lname} WHERE d = TEXT '2025-01-01'",
        f"SELECT id FROM {lname} WHERE ts = TEXT '2025-01-01 00:00:00'",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(bad_q)});")

    # Valid TypedString & BUG-I2-5 half-to-even sub-microsecond timestamp rounding
    for good_q in (
        f"SELECT id FROM {lname} WHERE d = DATE '2025-01-01' ORDER BY id ASC",
        f"SELECT id FROM {lname} WHERE ts = TIMESTAMP '2025-01-01 00:00:00' ORDER BY id ASC",
        f"SELECT id FROM {lname} WHERE s = TEXT '123' ORDER BY id ASC",
        f"SELECT id FROM {lname} WHERE ts = '2025-01-01 00:00:00.0000005' ORDER BY id ASC",
        f"SELECT id FROM {lname} WHERE ts = '2025-01-01 00:00:00.0000015' ORDER BY id ASC",
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            good_q,
            good_q.replace(lname, src),
            schema=ctx.schema_name,
            ordered=True,
            int_cols=("id",),
        )

    # BUG-I2-6: Unaliased AVG(k32) and AVG(k32 + 100) must not collide
    avg_rows = oracle.query_lamina(
        ctx.cfg,
        f"SELECT k16, AVG(k32), AVG(k32 + 100) FROM {lname} GROUP BY k16 ORDER BY AVG(k32 + 100) DESC",
        schema=ctx.schema_name,
    )
    pg_avg_rows = oracle.query_pg_oracle(
        ctx.cfg,
        f"SELECT k16, AVG(k32)::float8 AS a0, AVG(k32 + 100)::float8 AS a1 FROM {src} GROUP BY k16 ORDER BY a1 DESC",
        schema=ctx.schema_name,
    )
    assert len(avg_rows) == len(pg_avg_rows) == 5
    for lr, pr in zip(avg_rows, pg_avg_rows):
        assert lr["k16"] == pr["k16"]
        assert abs(float(lr["avg(k32)"]) - float(pr["a0"])) < 1e-9
        assert abs(float(lr["avg(k32 + Int64(100))"]) - float(pr["a1"])) < 1e-9


@test_case(
    id="t2_f10_pg_f64_overflow_before_nan_multigranule",
    tier=2,
    feature="F10",
    related_features=("F2",),
    description="BUG-I2-4 regression: F64 overflow in granule 0 must not be masked by NaN in granule 1 (ungrouped & grouped)",
)
def t2_f10_pg_f64_overflow_before_nan_multigranule(ctx: VerusTestContext) -> None:
    src = ctx.qname("src_f8_ovf_nan")
    lname = ctx.lamina_name("f8_ovf_nan")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (g integer, f double precision);
        INSERT INTO {src}
        SELECT 1, 1e308::float8 FROM generate_series(1, 8192);
        INSERT INTO {src} VALUES
          (1, 'NaN'::float8),
          (2, 'NaN'::float8),
          (2, 1e308::float8),
          (2, 1e308::float8);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )

    for bad_q in (
        f"SELECT SUM(f) AS sf FROM {lname}",
        f"SELECT AVG(f) AS af FROM {lname}",
        f"SELECT AVG(f) AS af FROM {lname} WHERE g = 1",
        f"SELECT SUM(f) AS sf FROM {lname} WHERE g = 1",
        f"SELECT g, SUM(f) AS sf, AVG(f) AS af, MIN(f) AS mn, MAX(f) AS mx FROM {lname} GROUP BY g ORDER BY g",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(bad_q)});")

    # g=2 has NaN before 1e308 + 1e308 in a single granule -> succeeds with NaN (JSON null)
    g2_rows = oracle.query_lamina(
        ctx.cfg,
        f"SELECT g, SUM(f) AS sf, AVG(f) AS af FROM {lname} WHERE g = 2 GROUP BY g",
        schema=ctx.schema_name,
    )
    assert len(g2_rows) == 1
    assert g2_rows[0]["g"] == 2


@test_case(
    id="t2_f02_pg_scan_offset_without_limit_and_ungrouped_select",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-I3-1/2 regression: ScanSelect & GroupBy OFFSET without LIMIT on >10k rows, plus rejection of ungrouped SELECT/ORDER BY expressions",
)
def t2_f02_pg_scan_offset_without_limit_and_ungrouped_select(
    ctx: VerusTestContext,
) -> None:
    src = ctx.qname("src_i3")
    lname = ctx.lamina_name("i3_tbl")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, k16 smallint, k32 integer, s text);
        INSERT INTO {src}
        SELECT g, (g % 5)::smallint, g * 10, 'r_' || (g % 7)::text
        FROM generate_series(1, 15000) AS g;
        SELECT lamina.convert_table_sorted({sql_literal(src)}::regclass, {sql_literal(lname)}, ARRAY['id']);
        """
    )

    # BUG-I3-1: ScanSelect ordered & unordered OFFSET without LIMIT on 15,000-row table
    for q, ordered in (
        (f"SELECT id FROM {lname} ORDER BY id ASC OFFSET 12000", True),
        (f"SELECT id FROM {lname} ORDER BY id ASC OFFSET 5000", True),
        (f"SELECT id FROM {lname} ORDER BY id ASC OFFSET 15000", True),
        (f"SELECT id FROM {lname} ORDER BY id ASC OFFSET 9223372036854775807", True),
        (f"SELECT id, COUNT(*) AS c FROM {lname} GROUP BY id ORDER BY id ASC OFFSET 12000", True),
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            q,
            q.replace(lname, src),
            schema=ctx.schema_name,
            ordered=ordered,
            int_cols=("id", "c") if "COUNT" in q else ("id",),
            context=q,
        )

    # Unordered OFFSET 12000 without LIMIT must return all 3000 remaining rows
    unord_rows = oracle.query_lamina(
        ctx.cfg,
        f"SELECT id FROM {lname} OFFSET 12000",
        schema=ctx.schema_name,
    )
    assert len(unord_rows) == 3000, f"expected 3000 rows, got {len(unord_rows)}"

    # Remaining rows > MAX_RESULT_ROWS (10,000) without LIMIT must error instead of truncating
    for ovf_q in (
        f"SELECT id FROM {lname} ORDER BY id ASC OFFSET 4000",
        f"SELECT id FROM {lname} OFFSET 4000",
        f"SELECT id, COUNT(*) AS c FROM {lname} GROUP BY id ORDER BY id ASC OFFSET 4000",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(ovf_q)});")

    # BUG-I3-2: Ungrouped non-aggregate SELECT/ORDER BY columns must be rejected cleanly
    for bad_gb in (
        f"SELECT k16, k32, COUNT(*) AS c FROM {lname} GROUP BY k16",
        f"SELECT k16, k32, COUNT(*) AS c FROM {lname} GROUP BY 1",
        f"SELECT k16 AS x, k32, COUNT(*) AS c FROM {lname} GROUP BY x",
        f"SELECT k16 AS k32, COUNT(*) AS c FROM {lname} GROUP BY k32",
        f"SELECT COUNT(*) AS c, 1 FROM {lname} GROUP BY 1",
        f"SELECT k16, COUNT(*) AS c FROM {lname} GROUP BY k16 ORDER BY k32",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(bad_gb)});")

    # Valid GROUP BY with constant/alias/multi-key must match PG oracle
    for ok_gb, int_cols in (
        (f"SELECT k16, 42 AS kconst, COUNT(*) AS c FROM {lname} GROUP BY k16 ORDER BY k16 ASC", ("k16", "kconst", "c")),
        (f"SELECT k16 AS m, COUNT(*) AS c FROM {lname} GROUP BY m ORDER BY m ASC", ("m", "c")),
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            ok_gb,
            ok_gb.replace(lname, src),
            schema=ctx.schema_name,
            ordered=True,
            int_cols=int_cols,
            context=ok_gb,
        )


@test_case(
    id="t2_f02_pg_count_null_regexp_host_null_alias_and_f64_overflow",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-I4-1/2/4/5 regression: COUNT(NULL), run_regexp_host_agg NULL group, ScanSelect/GroupBy alias shadowing & ambiguity, 1e400 float overflow",
)
def t2_f02_pg_count_null_regexp_host_null_alias_and_f64_overflow(
    ctx: VerusTestContext,
) -> None:
    # 1. BUG-I4-1 + BUG-I4-5: COUNT(NULL) and overflowing float8 literals
    src = ctx.qname("src_i4")
    lname = ctx.lamina_name("i4_tbl")
    src_empty = ctx.qname("src_i4_empty")
    lname_empty = ctx.lamina_name("i4_empty")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, k16 smallint, k32 integer, f double precision);
        INSERT INTO {src} VALUES
          (1, 10, 100, 1.5),
          (2, 10, 200, 'Infinity'::float8),
          (3, 20, 100, '-Infinity'::float8),
          (4, NULL, 300, 2.5);
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        CREATE TABLE {src_empty} (id integer, k16 smallint);
        SELECT lamina.convert_table({sql_literal(src_empty)}::regclass, {sql_literal(lname_empty)});
        """
    )

    for q, int_cols in (
        (f"SELECT COUNT(NULL) AS c FROM {lname}", ("c",)),
        (f"SELECT COUNT(NULL) AS cn, COUNT(*) AS cs FROM {lname}", ("cn", "cs")),
        (f"SELECT k16, COUNT(NULL) AS c FROM {lname} GROUP BY k16 ORDER BY k16 ASC NULLS LAST", ("k16", "c")),
        (f"SELECT COUNT(NULL) AS c FROM {lname_empty}", ("c",)),
        (f"SELECT k16, COUNT(NULL) AS c FROM {lname_empty} GROUP BY k16", ("k16", "c")),
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            q,
            q.replace(lname, src).replace(lname_empty, src_empty),
            schema=ctx.schema_name,
            ordered=("ORDER BY" in q),
            int_cols=int_cols,
            context=q,
        )

    for bad_q in (
        f"SELECT SUM(NULL) FROM {lname}",
        f"SELECT AVG(NULL) FROM {lname}",
        f"SELECT MIN(NULL) FROM {lname}",
        f"SELECT MAX(NULL) FROM {lname}",
        f"SELECT COUNT(*) AS c FROM {lname} WHERE f = 1e400",
        f"SELECT COUNT(*) AS c FROM {lname} WHERE f = -1e400",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(bad_q)});")
    # PR #10 supports COUNT(DISTINCT NULL) returning 0
    assert oracle.query_lamina(
        ctx.cfg, f"SELECT COUNT(DISTINCT NULL) AS c FROM {lname}"
    ) == [{"c": 0}]

    # 2. BUG-I4-2: run_regexp_host_agg must preserve NULL group row
    src_rx = ctx.qname("src_i4_rx")
    lname_rx = ctx.lamina_name("i4_rx")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_rx} (s text);
        INSERT INTO {src_rx} VALUES
          ('https://example.org/a'),
          ('https://example.org/b'),
          (NULL),
          (''),
          (NULL);
        SELECT lamina.convert_table({sql_literal(src_rx)}::regclass, {sql_literal(lname_rx)});
        """
    )
    for rx_q in (
        f"SELECT REGEXP_REPLACE(s, '^https?://([^/]+)/.*$', '\\1') AS k, AVG(LENGTH(s)) AS l, COUNT(*) AS c FROM {lname_rx} GROUP BY k ORDER BY c DESC, k ASC NULLS LAST",
        f"SELECT REGEXP_REPLACE(s, '^https?://([^/]+)/.*$', '\\1') AS k, AVG(OCTET_LENGTH(s)) AS l, MIN(s) AS m, COUNT(*) AS c FROM {lname_rx} GROUP BY k ORDER BY c DESC, k ASC NULLS LAST",
        f"SELECT REGEXP_REPLACE(s, '^https?://([^/]+)/.*$', '\\1') AS k, AVG(LENGTH(s)) AS l, COUNT(*) AS c FROM {lname_rx} GROUP BY k ORDER BY c DESC, k ASC NULLS LAST LIMIT 2 OFFSET 1",
        f"SELECT REGEXP_REPLACE(s, '^https?://([^/]+)/.*$', '\\1') AS k, AVG(LENGTH(s)) AS l, COUNT(*) AS c FROM {lname_rx} WHERE s <> '' GROUP BY k ORDER BY c DESC, k ASC NULLS LAST",
    ):
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            rx_q,
            rx_q.replace(lname_rx, src_rx),
            schema=ctx.schema_name,
            ordered=True,
            int_cols=("c",),
            float_cols=("l",),
            context=rx_q,
        )

    # 3. BUG-I4-4: ScanSelect & GroupBy output alias shadowing + ambiguity rejection
    src_sw = ctx.qname("src_i4_swap")
    lname_sw = ctx.lamina_name("i4_swap")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src_sw} (k16 smallint, k32 integer);
        INSERT INTO {src_sw} VALUES (30, 100), (10, 300), (20, 200);
        SELECT lamina.convert_table({sql_literal(src_sw)}::regclass, {sql_literal(lname_sw)});
        """
    )
    for sw_q in (
        f"SELECT k16 AS k32, k32 AS k16 FROM {lname_sw} ORDER BY k32",
        f"SELECT k16 AS k32, k32 AS k16 FROM {lname_sw} ORDER BY (k32)",
        f"SELECT k16 AS k32, k32 AS k16 FROM {lname_sw} ORDER BY ((k32))",
        f"SELECT k16 AS k32, k32 AS k16 FROM {lname_sw} ORDER BY {lname_sw}.k32",
        f"SELECT k16 AS k32, k32 AS k16 FROM {lname_sw} ORDER BY ({lname_sw}.k32)",
        f"SELECT k16 AS k32, k32 AS k16, COUNT(*) AS c FROM {lname_sw} GROUP BY k16, k32 ORDER BY k32",
        f"SELECT k16 AS k32, k32 AS k16, COUNT(*) AS c FROM {lname_sw} GROUP BY k16, k32 ORDER BY (k32)",
        f"SELECT k16 AS k32, k32 AS k16, COUNT(*) AS c FROM {lname_sw} GROUP BY k16, k32 ORDER BY ((k32))",
        f"SELECT k16 AS x, COUNT(*) AS c FROM {lname_sw} GROUP BY (x) ORDER BY (x)",
        f"SELECT k16, COUNT(*) AS c FROM {lname_sw} GROUP BY k16 ORDER BY ((COUNT(*))), k16",
        f"SELECT k16 AS x, k32 AS x FROM {lname_sw} ORDER BY k16",
    ):
        pg_q = sw_q.replace(f"{lname_sw}.k32", f"{src_sw}.k32").replace(lname_sw, src_sw)
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            sw_q,
            pg_q,
            schema=ctx.schema_name,
            ordered=True,
            context=sw_q,
        )

    for ambig_q in (
        f"SELECT k16 AS x, k32 AS x FROM {lname_sw} ORDER BY x",
        f"SELECT k16 AS x, k32 AS x FROM {lname_sw} ORDER BY (x)",
        f"SELECT *, k16 AS k32 FROM {lname_sw} ORDER BY k32",
        f"SELECT *, k16 AS k32 FROM {lname_sw} ORDER BY (k32)",
        f"SELECT *, k16 AS k32 FROM {lname_sw} ORDER BY ((k32))",
        f"SELECT COUNT(*) AS x, k16 AS x FROM {lname_sw} GROUP BY x",
        f"SELECT COUNT(*) AS x, k16 AS x FROM {lname_sw} GROUP BY (x)",
        f"SELECT k16 AS x, k32 AS x, COUNT(*) AS c FROM {lname_sw} GROUP BY k16, k32 ORDER BY x",
        f"SELECT k16 AS x, k32 AS x, COUNT(*) AS c FROM {lname_sw} GROUP BY k16, k32 ORDER BY (x)",
    ):
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(ambig_q)});")


@test_case(
    id="t2_f13_pg_multifile_parquet_swapped_cols_and_dest_validation",
    tier=2,
    feature="F13",
    related_features=("F2",),
    description="BUG-I4-3 regression: multi-file ingest_parquet aligns swapped columns by name, rejects schema mismatches, and enforces valid destination names",
)
def t2_f13_pg_multifile_parquet_swapped_cols_and_dest_validation(
    ctx: VerusTestContext,
) -> None:
    tmp = ctx.make_tmp_dir("pq_swap")
    swap_dir = tmp / "swap"
    p_a = swap_dir / "a.parquet"
    p_b = swap_dir / "b.parquet"
    helpers.write_parquet_file(p_a, [("id", "i64", [1, 2, 3]), ("tag", "i64", [100, 200, 300])])
    helpers.write_parquet_file(p_b, [("tag", "i64", [400, 500, 600]), ("id", "i64", [4, 5, 6])])

    lname = ctx.lamina_name("pq_swap_ok")
    glob_pat = str(swap_dir / "*.parquet")
    res = ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(glob_pat)}, {sql_literal(lname)}, ARRAY['id'], NULL);"
    )
    assert res.stdout.strip() == "6", res.stdout

    rows = oracle.query_lamina(
        ctx.cfg,
        f"SELECT id, tag FROM {lname} ORDER BY id ASC",
        schema=ctx.schema_name,
    )
    assert rows == [
        {"id": 1, "tag": 100},
        {"id": 2, "tag": 200},
        {"id": 3, "tag": 300},
        {"id": 4, "tag": 400},
        {"id": 5, "tag": 500},
        {"id": 6, "tag": 600},
    ], rows

    # Invalid destination names must be rejected cleanly
    for bad_dest in ("bad;name", "1bad", "UPPER", ""):
        bad_name_err = ctx.exec_sql(
            f"SELECT lamina.ingest_parquet({sql_literal(str(p_a))}, {sql_literal(bad_dest)}, NULL, NULL);",
            check=False,
        )
        assert bad_name_err.returncode != 0, f"expected error for destination {bad_dest!r}"

    # Missing column across multi-file Parquet glob must be rejected cleanly
    miss_dir = tmp / "miss"
    helpers.write_parquet_file(miss_dir / "a.parquet", [("id", "i64", [1]), ("tag", "i64", [10])])
    helpers.write_parquet_file(miss_dir / "b.parquet", [("id", "i64", [2]), ("other", "i64", [20])])
    _assert_sql_error(
        ctx,
        f"SELECT lamina.ingest_parquet({sql_literal(str(miss_dir / '*.parquet'))}, {sql_literal(ctx.lamina_name('pq_miss'))}, NULL, NULL);",
    )

    # Incompatible column type across multi-file Parquet glob must be rejected cleanly
    type_dir = tmp / "badtype"
    helpers.write_parquet_file(type_dir / "a.parquet", [("id", "i64", [1]), ("tag", "i64", [10])])
    helpers.write_parquet_file(type_dir / "b.parquet", [("tag", "utf8", ["oops"]), ("id", "i64", [2])])
    _assert_sql_error(
        ctx,
        f"SELECT lamina.ingest_parquet({sql_literal(str(type_dir / '*.parquet'))}, {sql_literal(ctx.lamina_name('pq_badtype'))}, NULL, NULL);",
    )


@test_case(
    id="t2_f13_pg_append_preserved_across_rebuild_compact_and_threshold",
    tier=2,
    feature="F13",
    related_features=("F2",),
    description="BUG-I5-1 regression: append_table rows survive UPDATE/DELETE reconcile_table, compact_table, subsequent rebuilds, >=16 part compaction, and unlinked parquet compact_table",
)
def t2_f13_pg_append_preserved_across_rebuild_compact_and_threshold(
    ctx: VerusTestContext,
) -> None:
    # 1. convert_table_sorted + append_table + INSERT + reconcile_table + DELETE/UPDATE + reconcile_table
    s1 = ctx.qname("i5_src1")
    s2 = ctx.qname("i5_app1")
    s2_copy = ctx.qname("i5_app1_copy")
    l1 = ctx.lamina_name("i5_rec")
    ctx.exec_sql(
        f"""
        CREATE TABLE {s1} (id bigint, url text);
        INSERT INTO {s1} SELECT i::bigint, 'https://src.org/' || i::text FROM generate_series(1, 100) AS g(i);
        CREATE TABLE {s2} (id bigint, url text);
        INSERT INTO {s2} SELECT (1000 + i)::bigint, 'https://app.org/' || i::text FROM generate_series(1, 100) AS g(i);
        CREATE TABLE {s2_copy} AS TABLE {s2};
        SELECT lamina.convert_table_sorted({sql_literal(s1)}::regclass, {sql_literal(l1)}, ARRAY['id']);
        SELECT lamina.append_table({sql_literal(s2)}::regclass, {sql_literal(l1)}, 'drop');
        INSERT INTO {s1} SELECT g, 'https://ins.org/' || g::text FROM generate_series(101, 110) g;
        SELECT lamina.reconcile_table({sql_literal(l1)});
        DELETE FROM {s1} WHERE id = 50;
        UPDATE {s1} SET url = 'https://updated.org/51' WHERE id = 51;
        SELECT lamina.reconcile_table({sql_literal(l1)});
        """
    )
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, url FROM {l1} ORDER BY id",
        f"SELECT id, url FROM {s1} UNION ALL SELECT id, url FROM {s2_copy} ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="bug_i5_1_dml_reconcile",
    )

    # 2. compact_table preserves appended rows AND keeps them marked is_appended across a subsequent DELETE
    ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(l1)});")
    ctx.exec_sql(
        f"""
        DELETE FROM {s1} WHERE id = 52;
        SELECT lamina.reconcile_table({sql_literal(l1)});
        """
    )
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, url FROM {l1} ORDER BY id",
        f"SELECT id, url FROM {s1} UNION ALL SELECT id, url FROM {s2_copy} ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="bug_i5_1_compact_then_second_delete",
    )

    # 3. 16x append_table + INSERT + reconcile_table (>= COMPACT_PART_THRESHOLD = 16)
    s16 = ctx.qname("i5_s16")
    app16_oracle = ctx.qname("i5_app16_oracle")
    l16 = ctx.lamina_name("i5_16")
    ctx.exec_sql(
        f"""
        CREATE TABLE {s16} (id integer, v text);
        INSERT INTO {s16} VALUES (1, 'base_1');
        CREATE TABLE {app16_oracle} (id integer, v text);
        SELECT lamina.convert_table({sql_literal(s16)}::regclass, {sql_literal(l16)});
        """
    )
    for k in range(1, 17):
        stg_k = ctx.qname(f"i5_stg_{k}")
        ctx.exec_sql(
            f"""
            CREATE TABLE {stg_k} (id integer, v text);
            INSERT INTO {stg_k} VALUES ({100 + k}, 'app_{k}');
            INSERT INTO {app16_oracle} VALUES ({100 + k}, 'app_{k}');
            SELECT lamina.append_table({sql_literal(stg_k)}::regclass, {sql_literal(l16)}, 'drop');
            """
        )
    assert len(helpers.get_parts(ctx.cfg, l16)) == 17
    ctx.exec_sql(
        f"""
        INSERT INTO {s16} VALUES (2, 'new_insert');
        SELECT lamina.reconcile_table({sql_literal(l16)});
        """
    )
    parts16 = helpers.get_parts(ctx.cfg, l16)
    assert len(parts16) <= 2, f"Expected threshold compaction to <= 2 parts, got {parts16}"
    oracle.assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {l16} ORDER BY id",
        f"SELECT id, v FROM {s16} UNION ALL SELECT id, v FROM {app16_oracle} ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="bug_i5_1_threshold_16_parts",
    )

    # 4. Unlinked ingest_parquet + append_table + compact_table
    tmp = ctx.make_tmp_dir("pq_compact_app")
    pq_file = helpers.write_parquet_file(tmp / "base.parquet", [("id", "i64", [1, 2, 3])])
    l_pq = ctx.lamina_name("i5_pq_app")
    stg_pq = ctx.qname("i5_pq_stg")
    ctx.exec_sql(
        f"""
        SELECT lamina.ingest_parquet({sql_literal(str(pq_file))}, {sql_literal(l_pq)}, ARRAY['id'], NULL);
        CREATE TABLE {stg_pq} (id bigint);
        INSERT INTO {stg_pq} SELECT (10 + i)::bigint FROM generate_series(1, 3) AS g(i);
        SELECT lamina.append_table({sql_literal(stg_pq)}::regclass, {sql_literal(l_pq)}, 'drop');
        SELECT lamina.compact_table({sql_literal(l_pq)});
        """
    )
    pq_parts_after = helpers.get_parts(ctx.cfg, l_pq)
    assert len(pq_parts_after) == 1, pq_parts_after
    assert oracle.query_lamina(ctx.cfg, f"SELECT id FROM {l_pq} ORDER BY id") == [
        {"id": 1},
        {"id": 2},
        {"id": 3},
        {"id": 11},
        {"id": 12},
        {"id": 13},
    ]


@test_case(
    id="t2_f02_pg_invalid_and_shadowed_qualifiers_rejected",
    tier=2,
    feature="F2",
    related_features=("F11",),
    description="BUG-I5-2 regression: reject nonexistent table/schema qualifiers and shadowed table names matching PostgreSQL 17",
)
def t2_f02_pg_invalid_and_shadowed_qualifiers_rejected(
    ctx: VerusTestContext,
) -> None:
    src = ctx.qname("i5_qual_src")
    lname = ctx.lamina_name("i5_qual")
    ctx.exec_sql(
        f"""
        CREATE TABLE {src} (id integer, k16 smallint, s text);
        INSERT INTO {src} VALUES (1, 10, 'alpha'), (2, 20, 'beta'), (3, 10, 'gamma');
        SELECT lamina.convert_table({sql_literal(src)}::regclass, {sql_literal(lname)});
        """
    )

    # Invalid qualifiers must error in BOTH PG 17 and pg_lamina
    for bad_template in (
        "SELECT bogus.k16 FROM {tbl}",
        "SELECT id FROM {tbl} WHERE bogus.k16 = 10",
        "SELECT id FROM {tbl} ORDER BY bogus.k16",
        "SELECT AVG(bogus.k16) FROM {tbl}",
        "SELECT COUNT(DISTINCT bogus.k16) FROM {tbl}",
        "SELECT bogus.k16, COUNT(*) FROM {tbl} GROUP BY bogus.k16",
        "SELECT {tbl}.k16 FROM {tbl} AS u",
        "SELECT id FROM {tbl} AS u WHERE {tbl}.k16 = 10",
        "SELECT id FROM {tbl} AS u ORDER BY {tbl}.k16",
        "SELECT public.{tbl}.k16 FROM {tbl} AS u",
        "SELECT bogus_schema.{tbl}.k16 FROM {tbl}",
        "SELECT a.b.{tbl}.k16 FROM {tbl}",
        'SELECT "U".k16 FROM {tbl} AS u',
        'SELECT u.k16 FROM {tbl} AS "U"',
        'SELECT "u".k16, COUNT(*) FROM {tbl} AS u GROUP BY "u".k16 ORDER BY "U".k16',
        'SELECT AVG("u".k16), k16 FROM {tbl} AS u GROUP BY k16 ORDER BY AVG("U".k16)',
        "SELECT REGEXP_REPLACE(s, 'a', 'x') AS r, COUNT(*) FROM {tbl} GROUP BY 1 ORDER BY REGEXP_REPLACE(s, 'A', 'X')",
        'SELECT REGEXP_REPLACE("u".s, \'a\', \'x\') AS r, COUNT(*) FROM {tbl} AS u GROUP BY 1 ORDER BY REGEXP_REPLACE("U".s, \'a\', \'x\')',
    ):
        lam_q = bad_template.format(tbl=lname)
        pg_q = bad_template.format(tbl=src)
        pg_res = ctx.exec_sql(pg_q, check=False)
        assert pg_res.returncode != 0, f"Expected PG 17 to reject: {pg_q}"
        _assert_sql_error(ctx, f"SELECT * FROM lamina.query({sql_literal(lam_q)});")

    # Valid qualifiers must execute cleanly and match PG 17
    for ok_template, ordered, int_cols, float_cols in (
        ("SELECT {tbl}.k16 FROM {tbl} ORDER BY {tbl}.id", True, ("k16",), ()),
        (
            "SELECT u.k16, u.s FROM {tbl} AS u WHERE u.k16 = 10 ORDER BY u.id",
            True,
            ("k16",),
            (),
        ),
        (
            "SELECT u.k16, COUNT(DISTINCT u.s) AS d, AVG(LENGTH(u.s)) AS al FROM {tbl} AS u GROUP BY u.k16 ORDER BY u.k16",
            True,
            ("k16", "d"),
            ("al",),
        ),
        (
            'SELECT "u".k16, COUNT(*) AS c FROM {tbl} AS u GROUP BY "u".k16 ORDER BY "u".k16',
            True,
            ("k16", "c"),
            (),
        ),
        (
            'SELECT AVG("u".k16) AS a, k16 FROM {tbl} AS u GROUP BY k16 ORDER BY AVG("u".k16)',
            True,
            ("k16",),
            ("a",),
        ),
        (
            "SELECT REGEXP_REPLACE(s, 'a', 'x') AS r, COUNT(*) AS c FROM {tbl} GROUP BY 1 ORDER BY REGEXP_REPLACE(s, 'a', 'x')",
            True,
            ("c",),
            (),
        ),
    ):
        lam_q = ok_template.format(tbl=lname)
        pg_q = ok_template.format(tbl=src)
        oracle.assert_lamina_matches_oracle(
            ctx.cfg,
            lam_q,
            pg_q,
            schema=ctx.schema_name,
            ordered=ordered,
            int_cols=int_cols,
            float_cols=float_cols,
            context=lam_q,
        )

    # public.<table>.col on FROM <table> and FROM public.<table>
    pub_src = f"public.{ctx.schema_name}_pub_qual"
    pub_lam = ctx.lamina_name("i5_pub_qual")
    ctx.exec_sql(
        f"""
        CREATE TABLE {pub_src} (id integer, k16 smallint);
        INSERT INTO {pub_src} VALUES (1, 10), (2, 20);
        SELECT lamina.convert_table({sql_literal(pub_src)}::regclass, {sql_literal(pub_lam)});
        """
    )
    try:
        for lam_q, pg_q in (
            (
                f"SELECT public.{pub_lam}.k16 FROM {pub_lam} ORDER BY id",
                f"SELECT {pub_src}.k16 FROM {pub_src} ORDER BY id",
            ),
            (
                f"SELECT public.{pub_lam}.k16 FROM public.{pub_lam} ORDER BY id",
                f"SELECT {pub_src}.k16 FROM {pub_src} ORDER BY id",
            ),
        ):
            oracle.assert_lamina_matches_oracle(
                ctx.cfg,
                lam_q,
                pg_q,
                schema=ctx.schema_name,
                ordered=True,
                int_cols=("k16",),
                context=lam_q,
            )
    finally:
        ctx.exec_sql(
            f"DELETE FROM lamina.tables WHERE name = {sql_literal(pub_lam)}; DROP TABLE IF EXISTS {pub_src};"
        )
