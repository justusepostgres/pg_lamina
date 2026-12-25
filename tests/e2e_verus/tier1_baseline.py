"""Tier 1 baseline feature coverage tests (F1..F13, >= 5 tests per feature)."""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import tomllib

from .helpers import (
    e2e_tmp_root,
    fixture_parquet_path,
    get_delta_row_count,
    get_parts,
    get_sync_state,
    get_table_meta,
    inspect_part_dir,
    read_part_member,
    list_on_disk_part_ids,
    list_source_triggers,
    read_zone_map_entries,
    repo_root,
    resolve_part_dir,
    run_cargo_local,
    run_lamina_core_consumer_test,
    run_verify_verus,
    table_storage_dir,
    write_parquet_file,
)
from .isolation import VerusTestContext, sql_ident, sql_literal
from .oracle import (
    assert_lamina_matches_oracle,
    compare_results,
    profile_lamina,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PostgresSession, run_psql
from .registry import test_case


def _strip_rust_comments(text: str) -> str:
    """Strip Rust `//` line comments and nested `/* ... */` block comments while preserving line numbers."""
    out: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        # Raw strings: r"...", r#"..."#, br"...", br#"..."#
        if ch == "r" or (ch == "b" and nxt == "r"):
            prefix_start = i
            j = i + (2 if ch == "b" else 1)
            hashes = 0
            while j < n and text[j] == "#":
                hashes += 1
                j += 1
            if j < n and text[j] == '"' and (
                prefix_start == 0 or not (text[prefix_start - 1].isalnum() or text[prefix_start - 1] == "_")
            ):
                out.append(text[prefix_start : j + 1])
                i = j + 1
                closing = '"' + ("#" * hashes)
                end = text.find(closing, i)
                if end == -1:
                    out.append(text[i:])
                    break
                out.append(text[i : end + len(closing)])
                i = end + len(closing)
                continue
        # Line comment: // ...
        if ch == "/" and nxt == "/":
            i += 2
            while i < n and text[i] != "\n":
                i += 1
            continue
        # Block comment: /* ... */ (supports Rust nesting, preserves newlines)
        if ch == "/" and nxt == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if text[i] == "/" and i + 1 < n and text[i + 1] == "*":
                    depth += 1
                    i += 2
                elif text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if text[i] == "\n":
                        out.append("\n")
                    i += 1
            out.append(" ")
            continue
        # Normal string literal: "..."
        if ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                c = text[i]
                out.append(c)
                i += 1
                if c == "\\" and i < n:
                    out.append(text[i])
                    i += 1
                elif c == '"':
                    break
            continue
        # Char literal (avoid mis-parsing Rust lifetimes like `'a`)
        if ch == "'":
            if i + 1 < n and text[i + 1] == "\\":
                end_q = text.find("'", i + 3)
                if end_q != -1 and "\n" not in text[i:end_q]:
                    out.append(text[i : end_q + 1])
                    i = end_q + 1
                    continue
            elif i + 2 < n and text[i + 2] == "'" and text[i + 1] != "\n":
                out.append(text[i : i + 3])
                i += 3
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def _pg_major() -> str:
    return os.environ.get("PG_MAJOR", "17").strip() or "17"


def _make_source_table_from_series(
    ctx: VerusTestContext,
    table_name: str,
    ddl_cols: str,
    select_expr: str,
    start_i: int,
    end_i: int,
) -> str:
    q = ctx.qname(table_name)
    ctx.exec_sql(
        f"""
        CREATE TABLE {q} ({ddl_cols});
        INSERT INTO {q}
        SELECT {select_expr}
        FROM generate_series({start_i}, {end_i}) AS g(i);
        """
    )
    return q


# ===========================================================================
# F1: Standalone lamina_core crate & Cargo workspace (5 tests)
# ===========================================================================


@test_case(
    id="t1_f01_01_workspace_manifest_layout",
    tier=1,
    feature="F1",
    description="Root Cargo.toml and crates/lamina_core/Cargo.toml declare workspace, v0.4.1, and zero forbidden deps",
)
def t1_f01_01_workspace_manifest_layout(_ctx: VerusTestContext) -> None:
    root = repo_root()
    root_manifest = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    core_manifest = tomllib.loads(
        (root / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8")
    )

    ws = root_manifest.get("workspace", {})
    assert ws.get("members") == [".", "crates/lamina_core"], f"Unexpected workspace members: {ws}"
    pkg = root_manifest.get("package", {})
    assert pkg.get("name") == "pg_lamina", f"Unexpected root package name: {pkg}"
    assert pkg.get("version") == "0.4.1", f"Expected root version 0.4.1, got {pkg.get('version')}"
    root_deps = root_manifest.get("dependencies", {})
    assert root_deps.get("lamina_core") == {"path": "crates/lamina_core"}, (
        f"Root Cargo.toml must link crates/lamina_core: {root_deps.get('lamina_core')}"
    )

    core_pkg = core_manifest.get("package", {})
    assert core_pkg.get("name") == "lamina_core", f"Unexpected core name: {core_pkg}"
    assert core_pkg.get("version") == "0.4.1", f"Unexpected core version: {core_pkg}"

    core_deps = core_manifest.get("dependencies", {})
    assert core_deps.get("vstd") == "=0.0.0-2026-12-13-1030", (
        f"Unexpected lamina_core vstd pin: {core_deps}"
    )
    forbidden = {
        "pgrx",
        "arrow",
        "arrow-json",
        "parquet",
        "sqlparser",
        "rayon",
        "zstd",
        "lz4_flex",
        "regex",
        "serde",
        "tokio",
    }
    overlap = forbidden.intersection(core_deps.keys())
    assert not overlap, f"Forbidden dependencies found in lamina_core: {sorted(overlap)}"


@test_case(
    id="t1_f01_02_lamina_core_cargo_test",
    tier=1,
    feature="F1",
    description="Standalone cargo test -p lamina_core --locked passes",
)
def t1_f01_02_lamina_core_cargo_test(_ctx: VerusTestContext) -> None:
    res = run_cargo_local(["test", "-p", "lamina_core", "--locked"])
    combined = res.stdout + "\n" + res.stderr
    assert "test result: ok." in combined, f"Expected passing unit tests:\n{combined}"


@test_case(
    id="t1_f01_03_lamina_core_consumer_smoke",
    tier=1,
    feature="F1",
    description="External ephemeral crate links crates/lamina_core and uses all 7 public modules",
)
def t1_f01_03_lamina_core_consumer_smoke(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::{utf8_char_len, ColAggState};
use lamina_core::codec::{encode_varint_u32, decode_utf8_varint_offsets};
use lamina_core::filter_zm::{cmp_ord, CmpOp};
use lamina_core::format::{
    BLOOM_BYTES_PER_GRANULE, ColType, FIXED_ZM_ENTRY_BYTES, FORMAT_MAGIC, FORMAT_VERSION,
    GRANULE_ROWS, MARK_ENTRY_BYTES, STRING_ZM_ENTRY_BYTES,
};
use lamina_core::index::{trigram_bloom_bits, KeyValue};
use lamina_core::tx_protocol::{ReconcileOutcome, TxProtocolState};
use lamina_core::writer_core::BlockFraming;

#[test]
fn consumer_links_all_modules() {
    assert_eq!(FORMAT_MAGIC, b"LMN2");
    assert_eq!(FORMAT_VERSION, 1);
    assert_eq!(GRANULE_ROWS, 8192);
    assert_eq!(FIXED_ZM_ENTRY_BYTES, 36);
    assert_eq!(STRING_ZM_ENTRY_BYTES, 40);
    assert_eq!(BLOOM_BYTES_PER_GRANULE, 8192);
    assert_eq!(MARK_ENTRY_BYTES, 24);
    assert_eq!(ColType::Bool.default_pg_oid(), 16);
    assert_eq!(ColType::I16.default_pg_oid(), 21);
    assert_eq!(ColType::I32.default_pg_oid(), 23);
    assert_eq!(ColType::I64.default_pg_oid(), 20);
    assert_eq!(ColType::F64.default_pg_oid(), 701);
    assert_eq!(ColType::Date32.default_pg_oid(), 1082);
    assert_eq!(ColType::TsMicro.default_pg_oid(), 1114);
    assert_eq!(ColType::Utf8.default_pg_oid(), 25);

    let mut buf = Vec::new();
    encode_varint_u32(2, &mut buf);
    buf.extend_from_slice(b"hi");
    let (offs, start) = decode_utf8_varint_offsets(&buf, 1).unwrap();
    assert_eq!(offs, vec![0, 2]);
    assert_eq!(start, 1);

    let (b1, b2) = trigram_bloom_bits(b'a', b'b', b'c');
    assert!((b1 >> 3) < 8192 && (b2 >> 3) < 8192);
    assert!(cmp_ord(KeyValue::I32(1).cmp_asc_nulls_last(&KeyValue::I32(2)), CmpOp::Lt));
    assert_eq!(utf8_char_len("λ".as_bytes()), 1);

    let st = ColAggState::new();
    assert_eq!(st.count, 0);
    let mut tx = TxProtocolState::initial();
    assert_eq!(tx.next_part_id, 0);
    let pid = tx.allocate_part_id();
    assert_eq!(pid, 0);
    assert_eq!(tx.next_part_id, 1);
    assert_eq!(ReconcileOutcome::UpToDate(7).row_count(), Some(7));
    let framing = BlockFraming::new(1024);
    assert_eq!(framing.bin_offset(), 0);
}
"""
    res = run_lamina_core_consumer_test("t1_f01_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f01_04_release_version_parity",
    tier=1,
    feature="F1",
    description="Release version scripts and pg_lamina.control match Cargo.toml version 0.4.1",
)
def t1_f01_04_release_version_parity(_ctx: VerusTestContext) -> None:
    root = repo_root()
    p1 = subprocess.run(
        [sys.executable, str(root / "ci" / "release-version.py"), "v0.4.1"],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    assert p1.returncode == 0, f"release-version.py failed: {p1.stderr}"
    assert p1.stdout.strip() == "0.4.1", f"Unexpected version output: {p1.stdout!r}"

    p2 = subprocess.run(
        [sys.executable, str(root / "ci" / "test-release-version.py")],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    assert p2.returncode == 0, f"test-release-version.py failed:\n{p2.stderr}"

    control = (root / "pg_lamina.control").read_text(encoding="utf-8")
    assert "default_version = '0.4.1'" in control, "pg_lamina.control missing 0.4.1"


@test_case(
    id="t1_f01_05_lamina_core_pure_safe_rust",
    tier=1,
    feature="F1",
    description="crates/lamina_core/src contains zero std::fs, pgrx, arrow, parquet, sqlparser, rayon, zstd, lz4_flex, or regex usage",
)
def t1_f01_05_lamina_core_pure_safe_rust(_ctx: VerusTestContext) -> None:
    src_dir = repo_root() / "crates" / "lamina_core" / "src"
    rs_files = sorted(src_dir.rglob("*.rs"))
    assert len(rs_files) >= 8, f"Expected >= 8 source files in lamina_core, found {len(rs_files)}"

    forbidden_re = re.compile(
        r"\b(std::fs|pgrx|arrow|parquet|sqlparser|rayon|zstd|lz4_flex|regex)\b"
    )
    hits: list[str] = []
    for path in rs_files:
        stripped = _strip_rust_comments(path.read_text(encoding="utf-8"))
        for lineno, line in enumerate(stripped.splitlines(), 1):
            m = forbidden_re.search(line)
            if m:
                hits.append(f"{path.name}:{lineno}: {m.group(1)}")
    assert not hits, f"Forbidden tokens in lamina_core: {hits}"


# ===========================================================================
# F2: pg_lamina integration & zero runtime overhead (6 tests)
# ===========================================================================


@test_case(
    id="t1_f02_01_pg_lamina_cargo_lib_tests",
    tier=1,
    feature="F2",
    description="pg_lamina builds and passes cargo test --lib under standard rustc",
)
def t1_f02_01_pg_lamina_cargo_lib_tests(_ctx: VerusTestContext) -> None:
    res = run_cargo_local(
        [
            "test",
            "--lib",
            "--locked",
            "--no-default-features",
            "--features",
            f"pg{_pg_major()}",
        ]
    )
    combined = res.stdout + "\n" + res.stderr
    assert "test result: ok." in combined, f"Expected passing lib tests:\n{combined}"


@test_case(
    id="t1_f02_02_cargo_fmt_check",
    tier=1,
    feature="F2",
    description="Workspace passes cargo fmt --all -- --check",
)
def t1_f02_02_cargo_fmt_check(_ctx: VerusTestContext) -> None:
    res = run_cargo_local(["fmt", "--all", "--", "--check"])
    assert res.ok, f"cargo fmt --check failed:\n{res.stdout}\n{res.stderr}"


@test_case(
    id="t1_f02_03_pg_extension_installed_and_gucs",
    tier=1,
    feature="F2",
    description="pg_lamina 0.4.1 extension and Format v2 GUCs are active in PostgreSQL",
)
def t1_f02_03_pg_extension_installed_and_gucs(ctx: VerusTestContext) -> None:
    with ctx.open_session() as sess:
        res = sess.execute(
            "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';"
        )
        assert res.stdout.strip() == "0.4.1", f"Unexpected extversion: {res.stdout!r}"

        # Trigger _PG_init in this backend session so custom lamina.* GUCs are registered.
        sess.execute("SELECT lamina.reconcile_all();")

        for guc in (
            "lamina.query_workers",
            "lamina.storage_compression",
            "lamina.storage_format",
            "lamina.reconcile_interval_ms",
        ):
            g_res = sess.execute(f"SHOW {guc};")
            assert g_res.stdout.strip() != "", f"GUC {guc} returned empty value"


@test_case(
    id="t1_f02_04_pg_convert_all_types_oracle",
    tier=1,
    feature="F2",
    description="convert_table converts all 8 supported PG types to Format v2 and matches PG oracle",
)
def t1_f02_04_pg_convert_all_types_oracle(ctx: VerusTestContext) -> None:
    q = ctx.qname("all_types_src")
    lname = ctx.lamina_name("all_types")
    ctx.exec_sql(
        f"""
        CREATE TABLE {q} (
            id bigint,
            b boolean,
            i16 smallint,
            i32 integer,
            f64 double precision,
            d date,
            ts timestamp,
            txt text
        );
        INSERT INTO {q} VALUES
            (1, true,  -32000, -100000, -12.5, '2025-01-01', '2025-01-01 08:30:00', 'alpha'),
            (2, false,  0,      0,       0.0,   '2025-01-02', '2025-01-02 09:45:12.123456', ''),
            (3, NULL,   NULL,   NULL,    NULL,  NULL,         NULL,                  NULL),
            (4, true,   32000,  100000,  42.25, '2025-12-31', '2025-12-31 23:59:59', 'verus_🚀');
        SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});
        """
    )

    meta = get_table_meta(ctx.cfg, lname)
    assert meta is not None and meta["format_version"] == 2
    assert meta["row_count"] == 4
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    part_info = inspect_part_dir(resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    assert part_info["meta"]["row_count"] == 4

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, b, i16, i32, f64, d, ts, txt FROM {lname} ORDER BY id",
        f"SELECT id, b, i16, i32, f64, d, ts, txt FROM all_types_src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "i16", "i32"),
        float_cols=("f64",),
        timestamp_cols=("ts",),
        context="all_types_roundtrip",
    )


@test_case(
    id="t1_f02_05_ingest_parquet_fixture_and_profile",
    tier=1,
    feature="F2",
    description="ingest_parquet on events.parquet runs on native_v2 engine and matches PG oracle",
)
def t1_f02_05_ingest_parquet_fixture_and_profile(ctx: VerusTestContext) -> None:
    parquet_path = fixture_parquet_path("events.parquet")
    assert parquet_path.is_file(), f"Missing fixture: {parquet_path}"
    q_schema = ctx.qname("src_events")
    lname = ctx.lamina_name("events")
    ctx.exec_sql(
        f"""
        CREATE TABLE {q_schema} (
            id bigint,
            counter_id integer,
            region_id integer,
            event_date date,
            event_time timestamp,
            phrase text,
            url text,
            amount double precision
        );
        SELECT lamina.ingest_parquet(
            {sql_literal(str(parquet_path))},
            {sql_literal(lname)},
            NULL,
            {sql_literal(q_schema)}::regclass
        );
        """
    )

    prof = profile_lamina(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(id) AS s FROM {lname}",
    )
    assert prof.get("engine") == "native_v2", f"Unexpected engine: {prof}"
    assert prof.get("row_count") == 1, f"Unexpected row_count: {prof}"
    assert isinstance(prof.get("elapsed_ms"), (int, float))
    phases = prof.get("phases_ms", {})
    assert "catalog" in phases and "execute" in phases, f"Unexpected phases_ms: {prof}"
    assert prof["rows"] == [{"n": 4, "s": 10}], f"Unexpected profile rows: {prof['rows']}"

    rows = query_lamina(
        ctx.cfg,
        f"SELECT id, counter_id, region_id, phrase FROM {lname} ORDER BY id",
    )
    assert len(rows) == 4
    assert [r["id"] for r in rows] == [1, 2, 3, 4]


@test_case(
    id="t1_f02_06_compression_and_workers_gucs_oracle",
    tier=1,
    feature="F2",
    description="zstd/lz4 storage_compression and query_workers GUCs produce identical oracle-verified results",
)
def t1_f02_06_compression_and_workers_gucs_oracle(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "guc_src",
        "id bigint, k integer, val bigint, tag text",
        "i::bigint, (i % 50)::integer, (i * 3)::bigint, 'item_' || (i % 10)",
        1,
        10_000,
    )
    lname_zstd = ctx.lamina_name("guc_zstd")
    lname_lz4 = ctx.lamina_name("guc_lz4")

    with ctx.open_session() as sess:
        sess.execute(
            f"""
            BEGIN;
            SET LOCAL lamina.storage_compression = 'zstd';
            SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname_zstd)});
            COMMIT;
            BEGIN;
            SET LOCAL lamina.storage_compression = 'lz4';
            SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname_lz4)});
            COMMIT;
            """
        )
        for lname in (lname_zstd, lname_lz4):
            for workers in (1, 4):
                sess.execute(f"SET lamina.query_workers = {workers};")
                assert_lamina_matches_oracle(
                    sess,
                    f"SELECT k, count(*) AS cnt, sum(val) AS total FROM {lname} GROUP BY k ORDER BY k",
                    "SELECT k, count(*) AS cnt, sum(val) AS total FROM guc_src GROUP BY k ORDER BY k",
                    schema=ctx.schema_name,
                    ordered=True,
                    int_cols=("k", "cnt", "total"),
                    context=f"{lname}_workers_{workers}",
                )


# ===========================================================================
# F3: Pinned Verus toolchain & CI verification job (5 tests)
# ===========================================================================


@test_case(
    id="t1_f03_01_verify_verus_passes_cleanly",
    tier=1,
    feature="F3",
    description="scripts/verify-verus.sh verifies lamina_core with 0 errors",
)
def t1_f03_01_verify_verus_passes_cleanly(_ctx: VerusTestContext) -> None:
    res = run_verify_verus()
    combined = res.stdout + "\n" + res.stderr
    assert "0 errors" in combined, f"Expected '0 errors' in Verus output:\n{combined}"
    assert "verified" in combined, f"Expected verified count in Verus output:\n{combined}"


@test_case(
    id="t1_f03_02_verify_script_pins_and_guard",
    tier=1,
    feature="F3",
    description="scripts/verify-verus.sh pins Verus 0.2026.12.13.c2ee748, Rust 1.100.1, SHA256s, --no-cheating, and admit/assume guard",
)
def t1_f03_02_verify_script_pins_and_guard(_ctx: VerusTestContext) -> None:
    text = (repo_root() / "scripts" / "verify-verus.sh").read_text(encoding="utf-8")
    assert 'VERUS_VERSION="0.2026.12.13.c2ee748"' in text
    assert 'REQUIRED_RUST="1.100.1"' in text
    assert "EXPECTED_SHA256=" in text
    assert "--no-cheating" in text
    assert "admit|assume" in text


@test_case(
    id="t1_f03_03_no_admit_or_assume_in_lamina_core",
    tier=1,
    feature="F3",
    description="Zero admit() or assume() invocations outside comments across crates/lamina_core/src",
)
def t1_f03_03_no_admit_or_assume_in_lamina_core(_ctx: VerusTestContext) -> None:
    src_dir = repo_root() / "crates" / "lamina_core" / "src"
    pat = re.compile(r"\b(admit|assume)\s*\(")
    hits: list[str] = []
    for path in sorted(src_dir.rglob("*.rs")):
        stripped = _strip_rust_comments(path.read_text(encoding="utf-8"))
        for lineno, line in enumerate(stripped.splitlines(), 1):
            if pat.search(line):
                hits.append(f"{path.name}:{lineno}: {line.strip()}")
    assert not hits, f"Found admit/assume calls: {hits}"


@test_case(
    id="t1_f03_04_ci_workflow_verus_job_and_release_gate",
    tier=1,
    feature="F3",
    description=".github/workflows/ci.yml defines verus CI job and gates release job on verus",
)
def t1_f03_04_ci_workflow_verus_job_and_release_gate(_ctx: VerusTestContext) -> None:
    ci_yml = (repo_root() / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "verus:" in ci_yml
    assert 'toolchain: "1.100.1"' in ci_yml
    assert "0.2026.12.13.c2ee748" in ci_yml
    assert "bash scripts/verify-verus.sh" in ci_yml
    assert re.search(r"needs:\s*\[[^\]]*\bverus\b", ci_yml), "release job must need verus"


@test_case(
    id="t1_f03_05_vstd_ghost_erasure_under_rustc",
    tier=1,
    feature="F3",
    description="lamina_core Cargo metadata enables Verus verification and erases ghost code under standard rustc",
)
def t1_f03_05_vstd_ghost_erasure_under_rustc(_ctx: VerusTestContext) -> None:
    manifest = tomllib.loads(
        (repo_root() / "crates" / "lamina_core" / "Cargo.toml").read_text(encoding="utf-8")
    )
    verus_meta = manifest.get("package", {}).get("metadata", {}).get("verus", {})
    assert verus_meta.get("verify") is True, f"Expected verify=true metadata: {manifest}"

    rust_src = r"""
use lamina_core::codec::{bit_is_set, pack_bitmap};
use lamina_core::format::{granule_row_count, MarkEntry};
use lamina_core::index::trigram_bloom_bits;
use lamina_core::tx_protocol::{decide_reconcile_action, ReconcileAction};

#[test]
fn verus_items_erase_cleanly_under_rustc() {
    assert_eq!(granule_row_count(20_000, 8192, 2), 3616);
    let mut bits = Vec::new();
    pack_bitmap(&[true, false, true, true], &mut bits);
    assert!(bit_is_set(&bits, 0) && !bit_is_set(&bits, 1) && bit_is_set(&bits, 3));

    let m = MarkEntry {
        block_offset: 64,
        compressed_len: 100,
        uncompressed_len: 200,
        offset_in_block: 32,
        granule_len: 168,
    };
    let mut raw = Vec::new();
    m.write_to(&mut raw);
    assert_eq!(MarkEntry::read_from(&raw).unwrap(), m);
    let (h1, h2) = trigram_bloom_bits(1, 2, 3);
    assert!(h1 < 65536 && h2 < 65536);
    assert_eq!(
        decide_reconcile_action(false, false, 5, 1, true, 16),
        ReconcileAction::IncrementalFlush
    );
}
"""
    res = run_lamina_core_consumer_test("t1_f03_05", rust_src)
    assert res.ok


# ===========================================================================
# F4: Varint LEB128 & offset decoding + StringArray unsafe safety (5 tests)
# ===========================================================================


@test_case(
    id="t1_f04_01_varint_leb128_roundtrip_and_validate",
    tier=1,
    feature="F4",
    description="encode_varint_u32 + decode_utf8_varint_offsets + validate_utf8_offsets_i32 round-trip empty, ASCII, multibyte, and 2-byte varint lengths",
)
def t1_f04_01_varint_leb128_roundtrip_and_validate(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_varint_offsets, encode_varint_u32, validate_utf8_offsets_i32,
};

#[test]
fn varint_roundtrip() {
    let long_s = "a".repeat(130);
    let huge_s = "z".repeat(16384);
    let inputs = vec!["", "hi", long_s.as_str(), "verus_🚀_λ", huge_s.as_str()];

    let mut payload = Vec::new();
    for s in &inputs {
        encode_varint_u32(s.len() as u32, &mut payload);
    }
    let expected_data_start = payload.len();
    for s in &inputs {
        payload.extend_from_slice(s.as_bytes());
    }

    let (offsets, data_start) = decode_utf8_varint_offsets(&payload, inputs.len()).unwrap();
    assert_eq!(data_start, expected_data_start);
    assert_eq!(offsets.len(), inputs.len() + 1);
    assert_eq!(offsets[0], 0);
    validate_utf8_offsets_i32(&offsets, inputs.len(), payload.len() - data_start).unwrap();

    let data = &payload[data_start..];
    for (idx, expected) in inputs.iter().enumerate() {
        let a = offsets[idx] as usize;
        let b = offsets[idx + 1] as usize;
        assert_eq!(std::str::from_utf8(&data[a..b]).unwrap(), *expected);
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f04_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f04_02_legacy_u32_and_rebased_i32_into_offsets",
    tier=1,
    feature="F4",
    description="decode_utf8_legacy_offsets and *_into decoders rebase offsets across consecutive granules",
)
def t1_f04_02_legacy_u32_and_rebased_i32_into_offsets(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{
    decode_utf8_legacy_offsets, decode_utf8_legacy_offsets_i32_into,
    decode_utf8_legacy_offsets_u32_into, decode_utf8_varint_offsets_i32_into,
    decode_utf8_varint_offsets_u32_into, encode_varint_u32, validate_utf8_offsets_i32,
};

#[test]
fn legacy_and_rebased_offsets() {
    // Legacy (rows + 1) cumulative u32 offset table: ["alpha", "", "β"] -> [0, 5, 5, 7]
    let strs = ["alpha", "", "β"];
    let mut legacy_payload = Vec::new();
    let mut cum = 0u32;
    legacy_payload.extend_from_slice(&cum.to_le_bytes());
    for s in strs {
        cum += s.len() as u32;
        legacy_payload.extend_from_slice(&cum.to_le_bytes());
    }
    let exp_start = legacy_payload.len();
    for s in strs {
        legacy_payload.extend_from_slice(s.as_bytes());
    }
    let (offs, ds) = decode_utf8_legacy_offsets(&legacy_payload, 3).unwrap();
    assert_eq!(ds, exp_start);
    assert_eq!(offs, vec![0, 5, 5, 7]);
    validate_utf8_offsets_i32(&offs, 3, legacy_payload.len() - ds).unwrap();

    let mut u32_out = Vec::new();
    assert_eq!(decode_utf8_legacy_offsets_u32_into(&legacy_payload, 3, &mut u32_out).unwrap(), ds);
    assert_eq!(u32_out, vec![0u32, 5, 5, 7]);

    // Varint u32_into + multi-granule rebased i32_into
    let mut v1 = Vec::new();
    encode_varint_u32(3, &mut v1);
    encode_varint_u32(2, &mut v1);
    v1.extend_from_slice(b"abcxy");

    let mut vu32 = Vec::new();
    assert_eq!(decode_utf8_varint_offsets_u32_into(&v1, 2, &mut vu32).unwrap(), 2);
    assert_eq!(vu32, vec![0u32, 3, 5]);

    let mut combined_i32 = vec![0i32];
    let ds1 = decode_utf8_varint_offsets_i32_into(&v1, 2, 0, &mut combined_i32).unwrap();
    let base2 = *combined_i32.last().unwrap();
    let ds2 = decode_utf8_legacy_offsets_i32_into(&legacy_payload, 3, base2, &mut combined_i32).unwrap();
    assert_eq!(ds1, 2);
    assert_eq!(ds2, exp_start);
    assert_eq!(combined_i32, vec![0, 3, 5, 10, 10, 12]);
    validate_utf8_offsets_i32(&combined_i32, 5, 12).unwrap();
}
"""
    res = run_lamina_core_consumer_test("t1_f04_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f04_03_string_dictionary_roundtrip",
    tier=1,
    feature="F4",
    description="encode_string_dict_payload and StringDictionary::from_decompressed preserve entries and empty_code",
)
def t1_f04_03_string_dictionary_roundtrip(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::StringDictionary;
use lamina_core::writer_core::encode_string_dict_payload;

#[test]
fn string_dict_roundtrip() {
    let vals = ["alpha", "", "beta", "γ🚀"];
    let payload = encode_string_dict_payload(&vals, 32).unwrap();
    let dict = StringDictionary::from_decompressed(&payload).unwrap();
    assert_eq!(dict.len(), 4);
    assert!(!dict.is_empty());
    assert_eq!(dict.empty_code(), Some(1));
    for (i, expected) in vals.iter().enumerate() {
        assert_eq!(dict.get_bytes(i as u16), expected.as_bytes());
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f04_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f04_04_pg_utf8_plain_varint_multigranule",
    tier=1,
    feature="F4",
    description="20,000-row table with unique >=24B multibyte UTF-8 strings stores as Plain and matches PG oracle",
)
def t1_f04_04_pg_utf8_plain_varint_multigranule(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "utf8_plain_src",
        "id bigint, s text",
        """
        i::bigint,
        CASE
            WHEN i % 500 = 0 THEN NULL
            WHEN i % 500 = 1 THEN ''
            ELSE '東京-λ-' || lpad(i::text, 20, '0') || '-🚀'
        END
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("utf8_plain")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    info = inspect_part_dir(resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    s_col = [c for c in info["meta"]["columns"] if c["name"] == "s"][0]
    assert s_col["encoding"] == "Plain", f"Expected Plain encoding, got {s_col}"

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, s FROM {lname} ORDER BY id LIMIT 100",
        "SELECT id, s FROM utf8_plain_src ORDER BY id LIMIT 100",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="utf8_plain_top100",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS total, count(s) AS non_null FROM {lname}",
        "SELECT count(*) AS total, count(s) AS non_null FROM utf8_plain_src",
        schema=ctx.schema_name,
        int_cols=("total", "non_null"),
        context="utf8_plain_counts",
    )


@test_case(
    id="t1_f04_05_pg_utf8_dict_u16_multigranule",
    tier=1,
    feature="F4",
    description="20,000-row low-cardinality UTF-8 table stores as DictU16 with col_<n>.dict and matches PG oracle",
)
def t1_f04_05_pg_utf8_dict_u16_multigranule(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "utf8_dict_src",
        "id bigint, s text",
        """
        i::bigint,
        CASE
            WHEN i % 100 = 0 THEN NULL
            WHEN i % 100 = 1 THEN ''
            ELSE 'category_λ_' || (i % 20)::text
        END
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("utf8_dict")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    info = inspect_part_dir(resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    s_idx = [idx for idx, c in enumerate(info["meta"]["columns"]) if c["name"] == "s"][0]
    assert info["meta"]["columns"][s_idx]["encoding"] == "DictU16"
    assert f"col_{s_idx}.dict" in info["file_sizes"], f"Missing .dict file: {info['file_sizes']}"

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT s, count(*) AS cnt FROM {lname} GROUP BY s ORDER BY cnt DESC, s ASC",
        "SELECT s, count(*) AS cnt FROM utf8_dict_src GROUP BY s ORDER BY cnt DESC, s ASC",
        schema=ctx.schema_name,
        int_cols=("cnt",),
        context="utf8_dict_groupby",
    )


# ===========================================================================
# F5: BlockPacker / MarkEntry framing & null bitmaps (5 tests)
# ===========================================================================


@test_case(
    id="t1_f05_01_mark_entry_roundtrip_and_valid",
    tier=1,
    feature="F5",
    description="MarkEntry::write_to / read_from round-trip preserves fields and enforces offset_in_block + granule_len <= uncompressed_len",
)
def t1_f05_01_mark_entry_roundtrip_and_valid(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::{MarkEntry, MARK_ENTRY_BYTES};

#[test]
fn mark_entry_roundtrip() {
    let m = MarkEntry {
        block_offset: (1u64 << 33) + 128,
        compressed_len: 1024,
        uncompressed_len: 4096,
        offset_in_block: 512,
        granule_len: 3584,
    };
    let mut buf = Vec::new();
    m.write_to(&mut buf);
    assert_eq!(buf.len(), MARK_ENTRY_BYTES);
    let decoded = MarkEntry::read_from(&buf).unwrap();
    assert_eq!(decoded, m);
    assert!(decoded.offset_in_block + decoded.granule_len <= decoded.uncompressed_len);
}
"""
    res = run_lamina_core_consumer_test("t1_f05_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f05_02_block_framing_multiblock_invariants",
    tier=1,
    feature="F5",
    description="BlockFraming emits valid MarkEntry rows across multiple blocks with exact offset bounds",
)
def t1_f05_02_block_framing_multiblock_invariants(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::{MarkEntry, MARK_ENTRY_BYTES};
use lamina_core::writer_core::BlockFraming;

#[test]
fn block_framing_multiblock() {
    let mut framing = BlockFraming::new(64);
    let payloads: Vec<Vec<u8>> = (0..10)
        .map(|i| vec![(i + 1) as u8; 25 + (i * 3)])
        .collect();

    let mut total_bytes = 0u64;
    for p in &payloads {
        if framing.should_flush_before_push(p.len()) {
            let comp_len = framing.pending_raw().len() / 2 + 8;
            framing.commit_flushed_block(comp_len).unwrap();
            total_bytes += comp_len as u64;
        }
        framing.push_granule_to_pending(p).unwrap();
        if framing.should_flush_after_push() {
            let comp_len = framing.pending_raw().len() / 2 + 8;
            framing.commit_flushed_block(comp_len).unwrap();
            total_bytes += comp_len as u64;
        }
    }
    if framing.has_pending() {
        let comp_len = framing.pending_raw().len() / 2 + 8;
        framing.commit_flushed_block(comp_len).unwrap();
        total_bytes += comp_len as u64;
    }

    let (bin_off, mrk_buf) = framing.into_parts();
    assert_eq!(bin_off, total_bytes);
    assert_eq!(mrk_buf.len(), payloads.len() * MARK_ENTRY_BYTES);

    for (idx, chunk) in mrk_buf.chunks_exact(MARK_ENTRY_BYTES).enumerate() {
        let entry = MarkEntry::read_from(chunk).unwrap();
        assert_eq!(entry.granule_len as usize, payloads[idx].len());
        assert!(entry.offset_in_block + entry.granule_len <= entry.uncompressed_len);
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f05_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f05_03_bitmap_pack_bit_is_set_and_parse_nulls",
    tier=1,
    feature="F5",
    description="pack_bitmap / bit_is_set exact bijection and NullBitmapBuilder / parse_nulls across mixed granules",
)
def t1_f05_03_bitmap_pack_bit_is_set_and_parse_nulls(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::{bit_is_set, pack_bitmap, parse_nulls, NullBitmapBuilder};

#[test]
fn bitmap_and_parse_nulls() {
    for len in [0usize, 1, 7, 8, 9, 130, 8192] {
        let bits: Vec<bool> = (0..len).map(|i| (i * 7 + 3) % 5 != 0).collect();
        let mut packed = Vec::new();
        pack_bitmap(&bits, &mut packed);
        assert_eq!(packed.len(), (len + 7) / 8);
        for (i, &expected) in bits.iter().enumerate() {
            assert_eq!(bit_is_set(&packed, i), expected);
        }
    }

    let mut builder = NullBitmapBuilder::new(20);
    // Granule 0: 10 rows, null-free (flag = 0)
    let g0 = [0u8, 42, 43];
    let rest0 = parse_nulls(&g0, 10, &mut builder, 0).unwrap();
    assert_eq!(rest0, &[42, 43]);

    // Granule 1: 10 rows, nullable (flag = 1 + 2-byte bitmap)
    let g1_valids: Vec<bool> = (0..10).map(|i| i % 2 == 0).collect();
    let mut g1 = vec![1u8];
    pack_bitmap(&g1_valids, &mut g1);
    g1.push(99);
    let rest1 = parse_nulls(&g1, 10, &mut builder, 10).unwrap();
    assert_eq!(rest1, &[99]);

    for r in 0..10 {
        assert!(builder.is_valid(r));
    }
    for r in 0..10 {
        assert_eq!(builder.is_valid(10 + r), g1_valids[r]);
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f05_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f05_04_pg_multigranule_mrk_bounds_on_disk",
    tier=1,
    feature="F5",
    description="25,000-row table produces 4 granules on disk with valid 24-byte .mrk entries",
)
def t1_f05_04_pg_multigranule_mrk_bounds_on_disk(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "mrk_src",
        "id bigint, b boolean, i16 smallint, i32 integer",
        "i::bigint, (i % 2 = 0), (i % 100)::smallint, (i * 10)::integer",
        1,
        25_000,
    )
    lname = ctx.lamina_name("mrk_check")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    assert parts[0]["granule_count"] == 4
    part_dir = resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    info = inspect_part_dir(part_dir)
    for col_idx in range(len(info["meta"]["columns"])):
        mrk_name = f"col_{col_idx}.mrk"
        raw = read_part_member(part_dir, mrk_name)
        assert len(raw) == 4 * 24, f"Expected 96 bytes for {mrk_name}, got {len(raw)}"
        prev_off = 0
        for off in range(0, len(raw), 24):
            blk_off, comp_len, uncomp_len, in_blk_off, gran_len = struct.unpack(
                "<QIIII", raw[off : off + 24]
            )
            assert blk_off >= prev_off
            assert comp_len > 0
            assert in_blk_off + gran_len <= uncomp_len
            prev_off = blk_off

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, sum(i32) AS s32 FROM {lname}",
        "SELECT count(*) AS n, sum(i32) AS s32 FROM mrk_src",
        schema=ctx.schema_name,
        int_cols=("n", "s32"),
        context="mrk_bounds_aggs",
    )


@test_case(
    id="t1_f05_05_pg_nullable_granule_bitmap_oracle",
    tier=1,
    feature="F5",
    description="Table with null-free, mixed-null, and all-null granules matches PG oracle on IS NULL / IS NOT NULL / COUNT",
)
def t1_f05_05_pg_nullable_granule_bitmap_oracle(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "null_bitmap_src",
        "id bigint, v integer",
        """
        i::bigint,
        CASE
            WHEN i <= 8192 THEN i::integer
            WHEN i <= 16384 THEN CASE WHEN i % 3 = 0 THEN NULL ELSE i::integer END
            ELSE NULL
        END
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("null_bm")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS total, count(v) AS non_null FROM {lname}",
        "SELECT count(*) AS total, count(v) AS non_null FROM null_bitmap_src",
        schema=ctx.schema_name,
        int_cols=("total", "non_null"),
        context="null_bm_counts",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS nulls FROM {lname} WHERE v IS NULL",
        "SELECT count(*) AS nulls FROM null_bitmap_src WHERE v IS NULL",
        schema=ctx.schema_name,
        int_cols=("nulls",),
        context="null_bm_is_null",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {lname} WHERE v IS NOT NULL ORDER BY id DESC LIMIT 50",
        "SELECT id, v FROM null_bitmap_src WHERE v IS NOT NULL ORDER BY id DESC LIMIT 50",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
        context="null_bm_is_not_null_top50",
    )


# ===========================================================================
# F6: PrimaryKeyIndex::encode / decode corruption resilience (5 tests)
# ===========================================================================


@test_case(
    id="t1_f06_01_pk_index_all_col_types_roundtrip",
    tier=1,
    feature="F6",
    description="PrimaryKeyIndex::encode and decode round-trip across all 8 ColTypes and KeyValue::Null",
)
def t1_f06_01_pk_index_all_col_types_roundtrip(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn pk_all_types_roundtrip() {
    let idx = PrimaryKeyIndex {
        key_types: vec![
            ColType::Bool,
            ColType::I16,
            ColType::I32,
            ColType::I64,
            ColType::F64,
            ColType::Date32,
            ColType::TsMicro,
            ColType::Utf8,
        ],
        entries: vec![
            vec![
                KeyValue::Bool(false),
                KeyValue::I16(-32000),
                KeyValue::I32(-100000),
                KeyValue::I64(-9_000_000_000),
                KeyValue::F64(-12.5),
                KeyValue::Date32(19000),
                KeyValue::TsMicro(1_700_000_000_000_000),
                KeyValue::Utf8("alpha_🚀".to_string()),
            ],
            vec![
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::I32(42),
                KeyValue::Null,
                KeyValue::F64(3.25),
                KeyValue::Null,
                KeyValue::Null,
                KeyValue::Utf8(String::new()),
            ],
        ],
    };
    let encoded = idx.encode();
    let decoded = PrimaryKeyIndex::decode(&encoded).unwrap();
    assert_eq!(decoded.key_types, idx.key_types);
    assert_eq!(decoded.entries, idx.entries);
}
"""
    res = run_lamina_core_consumer_test("t1_f06_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f06_02_pk_index_empty_and_composite_roundtrip",
    tier=1,
    feature="F6",
    description="Empty and 3-key composite PrimaryKeyIndex values round-trip cleanly",
)
def t1_f06_02_pk_index_empty_and_composite_roundtrip(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn pk_empty_and_composite() {
    let empty = PrimaryKeyIndex {
        key_types: vec![ColType::I64, ColType::Utf8],
        entries: vec![],
    };
    let dec_empty = PrimaryKeyIndex::decode(&empty.encode()).unwrap();
    assert_eq!(dec_empty.key_types, empty.key_types);
    assert!(dec_empty.entries.is_empty());

    let comp = PrimaryKeyIndex {
        key_types: vec![ColType::I32, ColType::Date32, ColType::Utf8],
        entries: (0..5)
            .map(|i| {
                vec![
                    KeyValue::I32(i * 10),
                    KeyValue::Date32(20000 + i),
                    KeyValue::Utf8(format!("k_{i}")),
                ]
            })
            .collect(),
    };
    let dec_comp = PrimaryKeyIndex::decode(&comp.encode()).unwrap();
    assert_eq!(dec_comp.key_types, comp.key_types);
    assert_eq!(dec_comp.entries, comp.entries);
}
"""
    res = run_lamina_core_consumer_test("t1_f06_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f06_03_pk_index_decode_rejects_corrupt_slices",
    tier=1,
    feature="F6",
    description="PrimaryKeyIndex::decode returns Err without panicking on malformed headers, tags, and truncated payloads",
)
def t1_f06_03_pk_index_decode_rejects_corrupt_slices(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::PrimaryKeyIndex;

#[test]
fn pk_decode_rejects_corrupt() {
    assert!(PrimaryKeyIndex::decode(&[]).is_err());
    assert!(PrimaryKeyIndex::decode(b"BAD!12345678").is_err());

    // Valid magic IDX1, num_keys=2, num_entries=1, but missing key_types
    let mut trunc_keys = Vec::new();
    trunc_keys.extend_from_slice(b"IDX1");
    trunc_keys.extend_from_slice(&2u32.to_le_bytes());
    trunc_keys.extend_from_slice(&1u32.to_le_bytes());
    trunc_keys.push(3u8);
    assert!(PrimaryKeyIndex::decode(&trunc_keys).is_err());

    // Unknown key type tag 99
    let mut bad_tag = Vec::new();
    bad_tag.extend_from_slice(b"IDX1");
    bad_tag.extend_from_slice(&1u32.to_le_bytes());
    bad_tag.extend_from_slice(&0u32.to_le_bytes());
    bad_tag.push(99u8);
    assert!(PrimaryKeyIndex::decode(&bad_tag).is_err());

    // Truncated Utf8 string payload
    let mut trunc_str = Vec::new();
    trunc_str.extend_from_slice(b"IDX1");
    trunc_str.extend_from_slice(&1u32.to_le_bytes());
    trunc_str.extend_from_slice(&1u32.to_le_bytes());
    trunc_str.push(8u8); // Utf8
    trunc_str.push(1u8); // present
    trunc_str.extend_from_slice(&50u32.to_le_bytes());
    trunc_str.extend_from_slice(b"short");
    assert!(PrimaryKeyIndex::decode(&trunc_str).is_err());
}
"""
    res = run_lamina_core_consumer_test("t1_f06_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f06_04_column_zone_maps_decode_roundtrip",
    tier=1,
    feature="F6",
    description="ColumnZoneMaps::decode round-trips FixedZoneMap and StringZoneMap payloads and rejects misaligned sizes",
)
def t1_f06_04_column_zone_maps_decode_roundtrip(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, FixedZoneMap, StringZoneMap};

#[test]
fn zm_decode_roundtrip() {
    let fzms = [
        FixedZoneMap {
            null_count: 1,
            min_raw: (-5i64).to_le_bytes(),
            max_raw: 99i64.to_le_bytes(),
            sum_raw: 1234i128.to_le_bytes(),
        },
        FixedZoneMap {
            null_count: 0,
            min_raw: 10i64.to_le_bytes(),
            max_raw: 20i64.to_le_bytes(),
            sum_raw: 30i128.to_le_bytes(),
        },
    ];
    let mut fixed_bytes = Vec::new();
    for z in &fzms {
        z.write_to(&mut fixed_bytes);
    }
    match ColumnZoneMaps::decode(ColType::I64, &fixed_bytes).unwrap() {
        ColumnZoneMaps::Fixed(decoded) => assert_eq!(decoded, fzms),
        _ => panic!("expected Fixed"),
    }
    assert!(ColumnZoneMaps::decode(ColType::I64, &fixed_bytes[..10]).is_err());

    let szms = [
        StringZoneMap::from_min_max_with_empty(0, true, Some(b"aa"), Some(b"zz")),
        StringZoneMap::from_min_max_with_empty(5, false, Some(b"bb"), Some(b"cc")),
    ];
    let mut str_bytes = Vec::new();
    for z in &szms {
        z.write_to(&mut str_bytes);
    }
    match ColumnZoneMaps::decode(ColType::Utf8, &str_bytes).unwrap() {
        ColumnZoneMaps::Utf8(decoded) => assert_eq!(decoded, szms),
        _ => panic!("expected Utf8"),
    }
    assert!(ColumnZoneMaps::decode(ColType::Utf8, &str_bytes[..15]).is_err());
}
"""
    res = run_lamina_core_consumer_test("t1_f06_04", rust_src)
    assert res.ok


@test_case(
    id="t1_f06_05_pg_sorted_part_primary_idx_and_mm_on_disk",
    tier=1,
    feature="F6",
    description="convert_table_sorted emits IDX1 primary.idx and valid .mm zone maps on disk",
)
def t1_f06_05_pg_sorted_part_primary_idx_and_mm_on_disk(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "sorted_disk_src",
        "k1 integer, k2 text, v bigint",
        "((i - 1) / 100)::integer, 'key_' || lpad((i % 100)::text, 4, '0'), i::bigint",
        1,
        17_000,
    )
    lname = ctx.lamina_name("sorted_disk")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(q)}::regclass, {sql_literal(lname)}, ARRAY['k1', 'k2']);"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    assert parts[0]["granule_count"] == 3
    part_dir = resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    info = inspect_part_dir(part_dir)
    assert info["has_primary_idx"] is True
    idx_bytes = read_part_member(part_dir, "primary.idx")
    assert idx_bytes[:4] == b"IDX1"
    num_keys, num_entries = struct.unpack("<II", idx_bytes[4:12])
    assert num_keys == 2
    assert num_entries == 3

    assert info["file_sizes"]["col_0.mm"] == 3 * 36
    assert info["file_sizes"]["col_1.mm"] == 3 * 40
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k1, k2, v FROM {lname} WHERE k1 = 85 AND k2 = 'key_0010'",
        "SELECT k1, k2, v FROM sorted_disk_src WHERE k1 = 85 AND k2 = 'key_0010'",
        schema=ctx.schema_name,
        int_cols=("k1", "v"),
        context="sorted_disk_lookup",
    )


# ===========================================================================
# F7: Prefix-truncated StringZoneMap pruning soundness (5 tests)
# ===========================================================================


@test_case(
    id="t1_f07_01_string_zm_has_empty_bit15_packing",
    tier=1,
    feature="F7",
    description="StringZoneMap::from_min_max_with_empty packs has_empty in bit 15 and exposes exact min_bytes/min_non_empty_bytes",
)
def t1_f07_01_string_zm_has_empty_bit15_packing(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::StringZoneMap;

#[test]
fn string_zm_empty_bit15() {
    let zm_empty = StringZoneMap::from_min_max_with_empty(2, true, Some(b"alpha"), Some(b"omega"));
    assert!(zm_empty.has_empty());
    assert_ne!(zm_empty.min_prefix_len & 0x8000, 0);
    assert_eq!(zm_empty.min_bytes(), b"");
    assert_eq!(zm_empty.min_non_empty_bytes(), Some(b"alpha".as_slice()));
    assert_eq!(zm_empty.max_bytes(), Some(b"omega".as_slice()));

    let zm_nonempty = StringZoneMap::from_min_max_with_empty(0, false, Some(b"alpha"), Some(b"omega"));
    assert!(!zm_nonempty.has_empty());
    assert_eq!(zm_nonempty.min_prefix_len & 0x8000, 0);
    assert_eq!(zm_nonempty.min_bytes(), b"alpha");

    let zm_only_empty = StringZoneMap::from_min_max_with_empty(1, true, None, Some(b""));
    assert!(zm_only_empty.has_empty());
    assert_eq!(zm_only_empty.min_bytes(), b"");
    assert_eq!(zm_only_empty.min_non_empty_bytes(), None);
}
"""
    res = run_lamina_core_consumer_test("t1_f07_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f07_02_string_zm_long_prefix_carry_and_unbounded",
    tier=1,
    feature="F7",
    description=">16-byte strings truncate min_prefix to 16B and carry-increment max_prefix (u16::MAX on 0xFF overflow)",
)
def t1_f07_02_string_zm_long_prefix_carry_and_unbounded(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::StringZoneMap;

#[test]
fn string_zm_long_prefix_and_carry() {
    let min_s = b"0123456789abcdef_tail_min";
    let max_s = b"0123456789abcdez_tail_max";
    let zm = StringZoneMap::from_min_max_with_empty(0, false, Some(min_s), Some(max_s));
    assert_eq!(zm.min_non_empty_bytes(), Some(&min_s[..16]));
    let max_b = zm.max_bytes().expect("carry should succeed");
    assert!(max_b >= max_s.as_slice());

    let ff = [0xFFu8; 20];
    let zm_unbounded = StringZoneMap::from_min_max_with_empty(0, false, Some(b"a"), Some(&ff));
    assert_eq!(zm_unbounded.max_prefix_len, u16::MAX);
    assert_eq!(zm_unbounded.max_bytes(), None);
}
"""
    res = run_lamina_core_consumer_test("t1_f07_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f07_03_string_zm_may_match_eq_range_neq_soundness",
    tier=1,
    feature="F7",
    description="StringZoneMap may_match_eq, may_match_range, and may_match_neq never emit false negatives",
)
def t1_f07_03_string_zm_may_match_eq_range_neq_soundness(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::filter_zm::{may_match_cmp, may_match_neq, CmpOp};
use lamina_core::format::ColType;
use lamina_core::index::{ColumnZoneMaps, KeyValue, StringZoneMap};

#[test]
fn string_zm_pruning_soundness() {
    let g0 = StringZoneMap::from_min_max_with_empty(0, true, Some(b"aa"), Some(b"az_long_suffix_1234"));
    let g1 = StringZoneMap::from_min_max_with_empty(0, false, Some(b"ba"), Some(b"bz"));
    let g2 = StringZoneMap::from_min_max_with_empty(8, false, None, None); // all null
    let zm = ColumnZoneMaps::Utf8(vec![g0, g1, g2]);

    assert!(zm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("".into()), 8));
    assert!(zm.may_match_eq(ColType::Utf8, 0, &KeyValue::Utf8("am".into()), 8));
    assert!(!zm.may_match_eq(ColType::Utf8, 1, &KeyValue::Utf8("".into()), 8));
    assert!(!zm.may_match_eq(ColType::Utf8, 2, &KeyValue::Utf8("aa".into()), 8));

    assert!(may_match_cmp(&zm, ColType::Utf8, 0, CmpOp::GtEq, &KeyValue::Utf8("ay".into()), 8));
    assert!(may_match_cmp(&zm, ColType::Utf8, 1, CmpOp::Lt, &KeyValue::Utf8("bc".into()), 8));
    assert!(!may_match_cmp(&zm, ColType::Utf8, 0, CmpOp::Gt, &KeyValue::Utf8("ca".into()), 8));

    assert!(may_match_neq(&zm, ColType::Utf8, 0, &KeyValue::Utf8("".into()), 8));
    assert!(!may_match_neq(&zm, ColType::Utf8, 2, &KeyValue::Utf8("x".into()), 8));
}
"""
    res = run_lamina_core_consumer_test("t1_f07_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f07_04_pg_sorted_long_string_eq_range_pruning",
    tier=1,
    feature="F7",
    description="Sorted 20,000-row table on >20-char strings emits multi-granule prefix .mm and matches PG oracle on =, BETWEEN, >=, <, <>",
)
def t1_f07_04_pg_sorted_long_string_eq_range_pruning(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "str_zm_src",
        "id bigint, k text",
        "i::bigint, 'prefix_shared_16_' || lpad(i::text, 6, '0') || '_end'",
        1,
        20_000,
    )
    lname = ctx.lamina_name("str_zm_sorted")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(q)}::regclass, {sql_literal(lname)}, ARRAY['k']);"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    pdir = resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    zms = read_zone_map_entries(pdir / "col_1.mm", "utf8")
    assert len(zms) == 3
    assert all(len(e["min_prefix"]) == 16 for e in zms)

    predicates = [
        ("eq", "k = 'prefix_shared_16_010000_end'"),
        ("between", "k BETWEEN 'prefix_shared_16_008000_end' AND 'prefix_shared_16_009000_end'"),
        ("ge_lt", "k >= 'prefix_shared_16_016000_end' AND k < 'prefix_shared_16_017000_end'"),
        ("neq", "k <> 'prefix_shared_16_010000_end'"),
    ]
    for tag, pred in predicates:
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx FROM {lname} WHERE {pred}",
            f"SELECT count(*) AS cnt, min(id) AS mn, max(id) AS mx FROM str_zm_src WHERE {pred}",
            schema=ctx.schema_name,
            int_cols=("cnt", "mn", "mx"),
            context=f"str_zm_{tag}",
        )


@test_case(
    id="t1_f07_05_pg_parquet_sorted_string_zm_with_empty",
    tier=1,
    feature="F7",
    description="Sorted Parquet ingest mixing empty strings, NULLs, and shared 16B prefixes sets has_empty and matches PG oracle",
)
def t1_f07_05_pg_parquet_sorted_string_zm_with_empty(ctx: VerusTestContext) -> None:
    tmp_dir = ctx.make_tmp_dir("pq_szm")
    pq_path = tmp_dir / "szm.parquet"
    n = 18_000
    ids = list(range(1, n + 1))
    keys: list[str | None] = []
    for i in ids:
        if i % 500 == 0:
            keys.append(None)
        elif i <= 200:
            keys.append("")
        else:
            keys.append(f"sharedprefix_0016_{i:06d}_v")
    write_parquet_file(pq_path, [("id", "i64", ids), ("k", "utf8", keys)], row_group_size=8192)

    lname = ctx.lamina_name("pq_szm")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)}, ARRAY['k']);"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    pdir = resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    zms = read_zone_map_entries(pdir / "col_1.mm", "utf8")
    assert any(e["has_empty"] for e in zms), f"Expected at least one granule with has_empty=True: {zms}"

    # Verify against expected counts directly via query_lamina + oracle SQL on a matching table
    q = ctx.qname("pq_szm_oracle")
    ctx.exec_sql(
        f"""
        CREATE TABLE {q} (id bigint, k text);
        INSERT INTO {q}
        SELECT i::bigint,
               CASE
                   WHEN i % 500 = 0 THEN NULL
                   WHEN i <= 200 THEN ''
                   ELSE 'sharedprefix_0016_' || lpad(i::text, 6, '0') || '_v'
               END
        FROM generate_series(1, {n}) AS g(i);
        """
    )
    for pred in ("k = ''", "k <> ''", "k >= 'sharedprefix_0016_009000_v' AND k <= 'sharedprefix_0016_009500_v'"):
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT count(*) AS cnt FROM {lname} WHERE {pred}",
            f"SELECT count(*) AS cnt FROM pq_szm_oracle WHERE {pred}",
            schema=ctx.schema_name,
            int_cols=("cnt",),
            context=f"pq_szm_{pred}",
        )


# ===========================================================================
# F8: Sparse PrimaryKeyIndex::range_for_prefix & cmp_asc_nulls_last (5 tests)
# ===========================================================================


@test_case(
    id="t1_f08_01_cmp_asc_nulls_last_total_order",
    tier=1,
    feature="F8",
    description="KeyValue::cmp_asc_nulls_last satisfies reflexivity, antisymmetry, transitivity, and Null > non-Null",
)
def t1_f08_01_cmp_asc_nulls_last_total_order(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use std::cmp::Ordering;
use lamina_core::index::KeyValue;

fn check_order_props(vals: &[KeyValue]) {
    for a in vals {
        assert_eq!(a.cmp_asc_nulls_last(a), Ordering::Equal);
        for b in vals {
            let ab = a.cmp_asc_nulls_last(b);
            let ba = b.cmp_asc_nulls_last(a);
            assert_eq!(ab, ba.reverse());
            for c in vals {
                let bc = b.cmp_asc_nulls_last(c);
                let ac = a.cmp_asc_nulls_last(c);
                if ab == Ordering::Less && bc == Ordering::Less {
                    assert_eq!(ac, Ordering::Less);
                }
                if ab == Ordering::Equal && bc == Ordering::Equal {
                    assert_eq!(ac, Ordering::Equal);
                }
            }
        }
    }
}

#[test]
fn cmp_asc_nulls_last_props() {
    check_order_props(&[
        KeyValue::I64(i64::MIN),
        KeyValue::I64(0),
        KeyValue::I64(42),
        KeyValue::Null,
    ]);
    check_order_props(&[
        KeyValue::F64(f64::NEG_INFINITY),
        KeyValue::F64(-0.0),
        KeyValue::F64(0.0),
        KeyValue::F64(1.5),
        KeyValue::F64(f64::INFINITY),
        KeyValue::F64(f64::NAN),
        KeyValue::Null,
    ]);
    check_order_props(&[
        KeyValue::Utf8(String::new()),
        KeyValue::Utf8("a".into()),
        KeyValue::Utf8("b".into()),
        KeyValue::Null,
    ]);
    assert_eq!(
        KeyValue::I32(999).cmp_asc_nulls_last(&KeyValue::Null),
        Ordering::Less
    );
}
"""
    res = run_lamina_core_consumer_test("t1_f08_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f08_02_range_for_prefix_single_and_composite",
    tier=1,
    feature="F8",
    description="PrimaryKeyIndex::range_for_prefix brackets matching granules with lo = first.saturating_sub(1) for single and composite keys",
)
def t1_f08_02_range_for_prefix_single_and_composite(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::ColType;
use lamina_core::index::{KeyValue, PrimaryKeyIndex};

#[test]
fn range_for_prefix_cases() {
    let idx = PrimaryKeyIndex {
        key_types: vec![ColType::I32, ColType::Utf8],
        entries: vec![
            vec![KeyValue::I32(10), KeyValue::Utf8("a".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("b".into())],
            vec![KeyValue::I32(20), KeyValue::Utf8("d".into())],
            vec![KeyValue::I32(40), KeyValue::Utf8("z".into())],
            vec![KeyValue::Null, KeyValue::Null],
        ],
    };
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(20)]), (0, 3));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(20), KeyValue::Utf8("c".into())]), (1, 2));
    assert_eq!(idx.range_for_prefix(&[KeyValue::I32(5)]), (0, 0));
    assert_eq!(idx.range_for_prefix(&[KeyValue::Null]), (3, 5));
    // Degenerate empty/overlong prefixes safely cover all entries
    assert_eq!(idx.range_for_prefix(&[]), (0, 5));
    assert_eq!(
        idx.range_for_prefix(&[KeyValue::I32(10), KeyValue::Utf8("a".into()), KeyValue::I32(1)]),
        (0, 5)
    );
}
"""
    res = run_lamina_core_consumer_test("t1_f08_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f08_03_pg_sorted_composite_pk_lookup",
    tier=1,
    feature="F8",
    description="25,000-row table sorted by (counter_id, event_date, id) matches PG oracle for 1-, 2-, and 3-key lookups",
)
def t1_f08_03_pg_sorted_composite_pk_lookup(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "comp_pk_src",
        "counter_id integer, event_date date, id bigint, payload text",
        "((i - 1) / 500)::integer, ('2025-01-01'::date + ((i % 5)::int)), i::bigint, 'p_' || i::text",
        1,
        25_000,
    )
    lname = ctx.lamina_name("comp_pk")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(q)}::regclass, {sql_literal(lname)}, ARRAY['counter_id', 'event_date', 'id']);"
    )

    for tag, pred in (
        ("1key", "counter_id = 16"),
        ("2key", "counter_id = 16 AND event_date = '2025-01-03'"),
        ("3key", "counter_id = 16 AND event_date = '2025-01-03' AND id = 8003"),
    ):
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT counter_id, event_date, id, payload FROM {lname} WHERE {pred} ORDER BY id",
            f"SELECT counter_id, event_date, id, payload FROM comp_pk_src WHERE {pred} ORDER BY id",
            schema=ctx.schema_name,
            ordered=True,
            int_cols=("counter_id", "id"),
            context=f"comp_pk_{tag}",
        )


@test_case(
    id="t1_f08_04_pg_sorted_nulls_last_pk_lookup",
    tier=1,
    feature="F8",
    description="Sorted table with NULL sort keys orders NULLs last and matches PG oracle on point, IS NULL, and ORDER BY queries",
)
def t1_f08_04_pg_sorted_nulls_last_pk_lookup(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "nulls_last_src",
        "k integer, id bigint",
        "CASE WHEN i % 20 = 0 THEN NULL ELSE (i % 100)::integer END, i::bigint",
        1,
        20_000,
    )
    lname = ctx.lamina_name("nulls_last")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(q)}::regclass, {sql_literal(lname)}, ARRAY['k', 'id']);"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {lname} WHERE k = 42 ORDER BY id LIMIT 50",
        "SELECT k, id FROM nulls_last_src WHERE k = 42 ORDER BY id LIMIT 50",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
        context="nulls_last_eq",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS cnt FROM {lname} WHERE k IS NULL",
        "SELECT count(*) AS cnt FROM nulls_last_src WHERE k IS NULL",
        schema=ctx.schema_name,
        int_cols=("cnt",),
        context="nulls_last_is_null",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT k, id FROM {lname} ORDER BY k ASC NULLS LAST, id ASC LIMIT 50",
        "SELECT k, id FROM nulls_last_src ORDER BY k ASC NULLS LAST, id ASC LIMIT 50",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("k", "id"),
        context="nulls_last_order",
    )


@test_case(
    id="t1_f08_05_pg_parquet_sorted_pk_ingest",
    tier=1,
    feature="F8",
    description="ingest_parquet with sort_keys emits primary.idx and matches PG oracle on composite prefix lookups",
)
def t1_f08_05_pg_parquet_sorted_pk_ingest(ctx: VerusTestContext) -> None:
    tmp_dir = ctx.make_tmp_dir("pq_pk")
    pq_path = tmp_dir / "pk.parquet"
    n = 20_000
    k1 = [(n - i) // 100 for i in range(n)]
    k2 = [f"seg_{i % 10}" for i in range(n)]
    vals = [i * 2 for i in range(n)]
    write_parquet_file(
        pq_path,
        [("k1", "i32", k1), ("k2", "utf8", k2), ("val", "i64", vals)],
        row_group_size=10_000,
    )
    lname = ctx.lamina_name("pq_pk")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)}, ARRAY['k1', 'k2']);"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) >= 1
    assert all(
        inspect_part_dir(resolve_part_dir(ctx.cfg, p["rel_path"]))["has_primary_idx"]
        for p in parts
    )

    rows = query_lamina(
        ctx.cfg,
        f"SELECT k1, k2, val FROM {lname} WHERE k1 = 100 AND k2 = 'seg_3' ORDER BY val",
    )
    expected_vals = sorted(i * 2 for i in range(n) if ((n - i) // 100) == 100 and (i % 10) == 3)
    expected = [{"k1": 100, "k2": "seg_3", "val": v} for v in expected_vals]
    compare_results(rows, expected, ordered=True, int_cols=("k1", "val"), context="pq_pk_lookup")


# ===========================================================================
# F9: Trigram Bloom filter soundness & bounds (5 tests)
# ===========================================================================


@test_case(
    id="t1_f09_01_trigram_bloom_bits_bounds",
    tier=1,
    feature="F9",
    description="trigram_bloom_bits always produces bit indices < 65536 and byte offsets < 8192",
)
def t1_f09_01_trigram_bloom_bits_bounds(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::trigram_bloom_bits;

#[test]
fn trigram_bits_bounds() {
    let samples = [
        (0u8, 0u8, 0u8),
        (255, 255, 255),
        (b'a', b'b', b'c'),
        (0xF0, 0x9F, 0x9A),
        (127, 128, 254),
    ];
    for &(b0, b1, b2) in &samples {
        let (h1, h2) = trigram_bloom_bits(b0, b1, b2);
        assert!(h1 < 65_536);
        assert!(h2 < 65_536);
        assert!((h1 >> 3) < BLOOM_BYTES_PER_GRANULE);
        assert!((h2 >> 3) < BLOOM_BYTES_PER_GRANULE);
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f09_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f09_02_trigram_bloom_insert_and_substring_soundness",
    tier=1,
    feature="F9",
    description="trigram_bloom_insert + trigram_bloom_may_contain returns true for all >=3-byte substrings and <3-byte needles",
)
def t1_f09_02_trigram_bloom_insert_and_substring_soundness(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::{trigram_bloom_insert, trigram_bloom_may_contain};

#[test]
fn trigram_substring_soundness() {
    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];
    let strings = [
        b"https://postgres.org/docs/17/lamina".as_slice(),
        b"verus_formal_verification_rocket".as_slice(),
    ];
    for s in strings {
        trigram_bloom_insert(&mut bf, s);
        for start in 0..s.len() {
            for end in (start + 3)..=s.len() {
                assert!(trigram_bloom_may_contain(&bf, &s[start..end]));
            }
        }
    }
    assert!(trigram_bloom_may_contain(&bf, b""));
    assert!(trigram_bloom_may_contain(&bf, b"a"));
    assert!(trigram_bloom_may_contain(&bf, b"ab"));
    assert!(!trigram_bloom_may_contain(&bf, b"zzz_absent_needle_xyz"));
}
"""
    res = run_lamina_core_consumer_test("t1_f09_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f09_03_encode_utf8_plain_populates_bloom",
    tier=1,
    feature="F9",
    description="encode_utf8_plain_granule populates trigram Bloom filter for every non-null string >= 3 bytes",
)
def t1_f09_03_encode_utf8_plain_populates_bloom(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::format::BLOOM_BYTES_PER_GRANULE;
use lamina_core::index::trigram_bloom_may_contain;
use lamina_core::writer_core::encode_utf8_plain_granule;

#[test]
fn plain_granule_populates_bloom() {
    let rows = vec![
        Some("https://example.com/alpha/12345"),
        None,
        Some(""),
        Some("https://example.com/beta/67890"),
    ];
    let mut granule_buf = Vec::new();
    let mut valid_buf = Vec::new();
    let mut offsets_buf = Vec::new();
    let mut bytes_buf = Vec::new();
    let mut bf = [0u8; BLOOM_BYTES_PER_GRANULE];

    let (_zm, null_cnt, _max_len) = encode_utf8_plain_granule(
        rows.len(),
        |i| rows[i],
        &mut granule_buf,
        &mut valid_buf,
        &mut offsets_buf,
        &mut bytes_buf,
        Some(&mut bf),
    )
    .unwrap();
    assert_eq!(null_cnt, 1);
    assert!(trigram_bloom_may_contain(&bf, b"alpha"));
    assert!(trigram_bloom_may_contain(&bf, b"67890"));
    assert!(trigram_bloom_may_contain(&bf, b"example.com"));
}
"""
    res = run_lamina_core_consumer_test("t1_f09_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f09_04_pg_like_contains_prefix_suffix_negated",
    tier=1,
    feature="F9",
    description="Plain UTF-8 table emits .bf on disk and matches PG oracle on LIKE contains, prefix, suffix, short, and NOT LIKE",
)
def t1_f09_04_pg_like_contains_prefix_suffix_negated(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "bloom_like_src",
        "id bigint, url text",
        "i::bigint, 'https://example.org/path/' || i::text || '/item-suffix-' || (i % 7)::text",
        1,
        20_000,
    )
    lname = ctx.lamina_name("bloom_like")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 1
    pdir = resolve_part_dir(ctx.cfg, parts[0]["rel_path"])
    info = inspect_part_dir(pdir)
    assert "col_1.bf" in info["file_sizes"], f"Expected col_1.bf on disk: {info['file_sizes']}"
    bf_bytes = (pdir / "col_1.bf").read_bytes()
    assert len(bf_bytes) > 4
    bf_uncomp_len = struct.unpack("<I", bf_bytes[:4])[0]
    assert bf_uncomp_len == parts[0]["granule_count"] * 8192

    patterns = (
        ("contains", "url LIKE '%/path/42/%'"),
        ("prefix", "url LIKE 'https://example.org/path/100/%'"),
        ("suffix", "url LIKE '%item-suffix-3'"),
        ("short", "url LIKE '%42%'"),
        ("negated", "url NOT LIKE '%item-suffix-0'"),
    )
    for tag, pred in patterns:
        assert_lamina_matches_oracle(
            ctx.cfg,
            f"SELECT count(*) AS cnt FROM {lname} WHERE {pred}",
            f"SELECT count(*) AS cnt FROM bloom_like_src WHERE {pred}",
            schema=ctx.schema_name,
            int_cols=("cnt",),
            context=f"bloom_{tag}",
        )


@test_case(
    id="t1_f09_05_pg_parquet_url_bloom_like",
    tier=1,
    feature="F9",
    description="Parquet-ingested unique long URLs emit .bf and match PG oracle on LIKE + ORDER BY LIMIT",
)
def t1_f09_05_pg_parquet_url_bloom_like(ctx: VerusTestContext) -> None:
    tmp_dir = ctx.make_tmp_dir("pq_bf")
    pq_path = tmp_dir / "urls.parquet"
    n = 20_000
    ids = list(range(1, n + 1))
    urls = [f"https://cdn.example.net/v1/bucket-{i % 50}/object-{i:06d}.json" for i in ids]
    write_parquet_file(pq_path, [("id", "i64", ids), ("url", "utf8", urls)], row_group_size=10_000)

    lname = ctx.lamina_name("pq_bf")
    ctx.exec_sql(
        f"SELECT lamina.ingest_parquet({sql_literal(str(pq_path))}, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    assert all(
        "col_1.bf" in inspect_part_dir(resolve_part_dir(ctx.cfg, p["rel_path"]))["file_sizes"]
        for p in parts
    )

    rows = query_lamina(
        ctx.cfg,
        f"SELECT id, url FROM {lname} WHERE url LIKE '%bucket-17%' ORDER BY id LIMIT 20",
    )
    expected = [
        {"id": i, "url": f"https://cdn.example.net/v1/bucket-{i % 50}/object-{i:06d}.json"}
        for i in ids
        if "bucket-17" in f"bucket-{i % 50}"
    ][:20]
    compare_results(rows, expected, ordered=True, int_cols=("id",), context="pq_bf_like")


# ===========================================================================
# F10: Zone-map 0-data-read aggregate fast path & F64 NaN fix (5 tests)
# ===========================================================================


@test_case(
    id="t1_f10_01_fixed_zm_encode_bool_int_f64_roundtrip",
    tier=1,
    feature="F10",
    description="encode_bool_granule, encode_int_granule, and encode_f64_granule produce exact FixedZoneMap summaries",
)
def t1_f10_01_fixed_zm_encode_bool_int_f64_roundtrip(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::index::FixedZoneMap;
use lamina_core::writer_core::{encode_bool_granule, encode_f64_granule, encode_int_granule};

#[test]
fn fixed_zm_encode_roundtrip() {
    let mut gbuf = Vec::new();
    let (bzm, bnulls) = encode_bool_granule(&[true, false, true], Some(&[true, false, true]), &mut gbuf);
    assert!(bnulls);
    assert_eq!(bzm.null_count, 1);
    assert_eq!(bzm.min_i64(), 1);
    assert_eq!(bzm.max_i64(), 1);
    assert_eq!(bzm.sum_i128(), 2);

    gbuf.clear();
    let (izm, inulls) = encode_int_granule(
        &[-10i32, 0, 25],
        Some(&[true, false, true]),
        |x| *x as i64,
        |x, b| b.extend_from_slice(&x.to_le_bytes()),
        &mut gbuf,
    );
    assert!(inulls);
    assert_eq!(izm.null_count, 1);
    assert_eq!(izm.min_i64(), -10);
    assert_eq!(izm.max_i64(), 25);
    assert_eq!(izm.sum_i128(), 15);

    gbuf.clear();
    let (fzm, fnulls) = encode_f64_granule(&[-2.5, 99.0, 7.5], Some(&[true, false, true]), &mut gbuf);
    assert!(fnulls);
    let mut raw = Vec::new();
    fzm.write_to(&mut raw);
    let fzm2 = FixedZoneMap::read_from(&raw);
    assert_eq!(fzm2.null_count, 1);
    assert_eq!(fzm2.min_f64(), -2.5);
    assert_eq!(fzm2.max_f64(), 7.5);
    assert_eq!(fzm2.sum_f64(), 5.0);
}
"""
    res = run_lamina_core_consumer_test("t1_f10_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f10_02_accumulate_fixed_zone_maps_multi_granule",
    tier=1,
    feature="F10",
    description="accumulate_fixed_zone_maps computes exact COUNT, MIN, MAX, SUM across null-free, all-null, and partial granules",
)
def t1_f10_02_accumulate_fixed_zone_maps_multi_granule(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::{accumulate_fixed_zone_maps, ColAggState};
use lamina_core::format::ColType;
use lamina_core::index::FixedZoneMap;

#[test]
fn accumulate_zm_multi_granule() {
    // 3 granules with granule_rows=4, total row_count=10 => granule row counts [4, 4, 2]
    let i_zms = [
        FixedZoneMap {
            null_count: 1,
            min_raw: (-5i64).to_le_bytes(),
            max_raw: 10i64.to_le_bytes(),
            sum_raw: 12i128.to_le_bytes(),
        },
        FixedZoneMap {
            null_count: 4, // all-NULL middle granule
            min_raw: 0i64.to_le_bytes(),
            max_raw: 0i64.to_le_bytes(),
            sum_raw: 0i128.to_le_bytes(),
        },
        FixedZoneMap {
            null_count: 0,
            min_raw: 2i64.to_le_bytes(),
            max_raw: 20i64.to_le_bytes(),
            sum_raw: 22i128.to_le_bytes(),
        },
    ];
    let mut st = ColAggState::new();
    accumulate_fixed_zone_maps(&mut st, ColType::I64, &i_zms, 10, 4);
    assert_eq!(st.count, 5);
    assert_eq!(st.min_i64, Some(-5));
    assert_eq!(st.max_i64, Some(20));
    assert_eq!(st.sum_i128, 34);
}
"""
    res = run_lamina_core_consumer_test("t1_f10_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f10_03_pg_unfiltered_int_bool_date_ts_zm_agg",
    tier=1,
    feature="F10",
    description="Unfiltered COUNT/MIN/MAX/SUM/AVG across smallint, integer, bigint, boolean, date, and timestamp match PG oracle",
)
def t1_f10_03_pg_unfiltered_int_bool_date_ts_zm_agg(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "zm_fixed_src",
        "b boolean, i16 smallint, i32 integer, i64 bigint, d date, ts timestamp",
        """
        CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 3 = 0) END,
        CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 100)::smallint END,
        CASE WHEN i % 10 = 0 THEN NULL ELSE (i * 2)::integer END,
        CASE WHEN i % 10 = 0 THEN NULL ELSE (i * 5)::bigint END,
        CASE WHEN i % 10 = 0 THEN NULL ELSE ('2024-01-01'::date + (i % 365)::int) END,
        CASE WHEN i % 10 = 0 THEN NULL ELSE ('2024-01-01 00:00:00'::timestamp + (i || ' seconds')::interval) END
        """,
        1,
        17_000,
    )
    lname = ctx.lamina_name("zm_fixed")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"""
        SELECT count(*) AS n, count(b) AS cb, count(i16) AS c16,
               min(i16) AS mn16, max(i16) AS mx16, sum(i16) AS s16,
               min(i32) AS mn32, max(i32) AS mx32, sum(i32) AS s32, avg(i32) AS a32,
               min(i64) AS mn64, max(i64) AS mx64, sum(i64) AS s64, avg(i64) AS a64,
               min(d) AS mnd, max(d) AS mxd,
               min(ts) AS mnts, max(ts) AS mxts
        FROM {lname}
        """,
        """
        SELECT count(*) AS n, count(b) AS cb, count(i16) AS c16,
               min(i16) AS mn16, max(i16) AS mx16, sum(i16) AS s16,
               min(i32) AS mn32, max(i32) AS mx32, sum(i32) AS s32, avg(i32) AS a32,
               min(i64) AS mn64, max(i64) AS mx64, sum(i64) AS s64, avg(i64) AS a64,
               min(d) AS mnd, max(d) AS mxd,
               min(ts) AS mnts, max(ts) AS mxts
        FROM zm_fixed_src
        """,
        schema=ctx.schema_name,
        int_cols=("n", "cb", "c16", "mn16", "mx16", "s16", "mn32", "mx32", "s32", "mn64", "mx64", "s64"),
        float_cols=("a32", "a64"),
        timestamp_cols=("mnts", "mxts"),
        context="zm_fixed_unfiltered",
    )


@test_case(
    id="t1_f10_04_pg_unfiltered_f64_finite_null_and_multipart",
    tier=1,
    feature="F10",
    description="Multi-part finite double precision + NULL table emits .mm and matches PG oracle for unfiltered aggs",
)
def t1_f10_04_pg_unfiltered_f64_finite_null_and_multipart(ctx: VerusTestContext) -> None:
    q1 = _make_source_table_from_series(
        ctx,
        "zm_f64_p1",
        "id bigint, f double precision",
        "i::bigint, CASE WHEN i % 7 = 0 THEN NULL ELSE ((i - 5000)::double precision * 0.25) END",
        1,
        10_000,
    )
    q2 = _make_source_table_from_series(
        ctx,
        "zm_f64_p2",
        "id bigint, f double precision",
        "i::bigint, CASE WHEN i % 5 = 0 THEN NULL ELSE ((i - 12000)::double precision * 0.5) END",
        10_001,
        17_000,
    )
    lname = ctx.lamina_name("zm_f64")
    ctx.exec_sql(
        f"""
        SELECT lamina.convert_table({sql_literal(q1)}::regclass, {sql_literal(lname)});
        SELECT lamina.append_table({sql_literal(q2)}::regclass, {sql_literal(lname)}, 'keep');
        """
    )
    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 2
    for p in parts:
        entries = read_zone_map_entries(resolve_part_dir(ctx.cfg, p["rel_path"]) / "col_1.mm", "f64")
        assert len(entries) == p["granule_count"]

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {lname}",
        """
        SELECT count(*) AS n, count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av
        FROM (SELECT * FROM zm_f64_p1 UNION ALL SELECT * FROM zm_f64_p2) u
        """,
        schema=ctx.schema_name,
        int_cols=("n", "cf"),
        float_cols=("mn", "mx", "sm", "av"),
        rel_tol=1e-7,
        abs_tol=1e-7,
        context="zm_f64_multipart",
    )


@test_case(
    id="t1_f10_05_pg_all_null_table_zone_map_aggs",
    tier=1,
    feature="F10",
    description="100% NULL numeric columns return count=0 and NULL min/max/sum/avg matching PG oracle",
)
def t1_f10_05_pg_all_null_table_zone_map_aggs(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "all_null_src",
        "id bigint, i_val bigint, f_val double precision",
        "i::bigint, NULL::bigint, NULL::double precision",
        1,
        100,
    )
    lname = ctx.lamina_name("all_null_zm")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    with PostgresSession(ctx.cfg) as sess:
        sess.execute("SET lamina.sql_dialect = 'postgres';")
        assert_lamina_matches_oracle(
            sess,
            f"""
            SELECT count(*) AS n, count(i_val) AS ci, min(i_val) AS mni, max(i_val) AS mxi, sum(i_val) AS si, avg(i_val) AS ai,
                   count(f_val) AS cf, min(f_val) AS mnf, max(f_val) AS mxf, sum(f_val) AS sf, avg(f_val) AS af
            FROM {lname}
            """,
            """
            SELECT count(*) AS n, count(i_val) AS ci, min(i_val) AS mni, max(i_val) AS mxi, sum(i_val) AS si, avg(i_val) AS ai,
                   count(f_val) AS cf, min(f_val) AS mnf, max(f_val) AS mxf, sum(f_val) AS sf, avg(f_val) AS af
            FROM all_null_src
            """,
            schema=ctx.schema_name,
            int_cols=("n", "ci", "cf"),
            context="all_null_zm_aggs",
        )


# ===========================================================================
# F11: ColAggState::merge parallel reduction algebra (5 tests)
# ===========================================================================


@test_case(
    id="t1_f11_01_col_agg_state_identity_element",
    tier=1,
    feature="F11",
    description="ColAggState::new() acts as left and right identity under ColAggState::merge",
)
def t1_f11_01_col_agg_state_identity_element(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

#[test]
fn col_agg_identity() {
    let mut a = ColAggState::new();
    a.count = 42;
    a.sum_i128 = 1000;
    a.sum_char_len = 250;
    a.sum_f64 = 12.5;
    a.min_i64 = Some(-9);
    a.max_i64 = Some(99);
    a.min_f64 = Some(-1.5);
    a.max_f64 = Some(8.25);
    a.min_str = Some(b"alpha".to_vec());
    a.max_str = Some(b"omega".to_vec());

    let id = ColAggState::new();
    let mut right_id = a.clone();
    right_id.merge(&id);
    assert_eq!(right_id, a);

    let mut left_id = id.clone();
    left_id.merge(&a);
    assert_eq!(left_id, a);
}
"""
    res = run_lamina_core_consumer_test("t1_f11_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f11_02_col_agg_state_associativity_and_commutativity",
    tier=1,
    feature="F11",
    description="ColAggState::merge is associative and commutative for count, sums, min, and max",
)
def t1_f11_02_col_agg_state_associativity_and_commutativity(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::ColAggState;

fn make_state(
    count: u64,
    sum_i128: i128,
    sum_char_len: i128,
    sum_f64: f64,
    min_i: i64,
    max_i: i64,
    min_s: &[u8],
    max_s: &[u8],
) -> ColAggState {
    ColAggState {
        count,
        sum_i128,
        sum_char_len,
        sum_f64,
        min_i64: Some(min_i),
        max_i64: Some(max_i),
        min_f64: Some(min_i as f64),
        max_f64: Some(max_i as f64),
        min_str: Some(min_s.to_vec()),
        max_str: Some(max_s.to_vec()),
    }
}

#[test]
fn col_agg_assoc_comm() {
    let a = make_state(3, 15, 10, 15.0, -5, 10, b"apple", b"mango");
    let b = make_state(5, -2, 24, -2.0, -20, 4, b"ant", b"zebra");
    let c = make_state(2, 100, 8, 100.0, 0, 50, b"banana", b"peach");

    let mut ab_c = a.clone();
    ab_c.merge(&b);
    ab_c.merge(&c);

    let mut bc = b.clone();
    bc.merge(&c);
    let mut a_bc = a.clone();
    a_bc.merge(&bc);
    assert_eq!(ab_c, a_bc);

    let mut ab = a.clone();
    ab.merge(&b);
    let mut ba = b.clone();
    ba.merge(&a);
    assert_eq!(ab, ba);
}
"""
    res = run_lamina_core_consumer_test("t1_f11_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f11_03_pg_filtered_parallel_agg_workers_1_vs_4",
    tier=1,
    feature="F11",
    description="Filtered ungrouped aggregates produce identical oracle-verified results under query_workers=1 and 4",
)
def t1_f11_03_pg_filtered_parallel_agg_workers_1_vs_4(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "par_agg_src",
        "id bigint, k integer, v bigint, s text",
        "i::bigint, (i % 100)::integer, (i * 7)::bigint, 's_' || (i % 50)::text",
        1,
        20_000,
    )
    lname = ctx.lamina_name("par_agg")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    with ctx.open_session() as sess:
        for workers in (1, 4):
            sess.execute(f"SET lamina.query_workers = {workers};")
            assert_lamina_matches_oracle(
                sess,
                f"SELECT count(*) AS cnt, sum(v) AS sm, min(v) AS mn, max(v) AS mx, avg(v) AS av, avg(length(s)) AS alen FROM {lname} WHERE k > 25",
                "SELECT count(*) AS cnt, sum(v) AS sm, min(v) AS mn, max(v) AS mx, avg(v) AS av, avg(length(s)) AS alen FROM par_agg_src WHERE k > 25",
                schema=ctx.schema_name,
                int_cols=("cnt", "sm", "mn", "mx"),
                float_cols=("av", "alen"),
                context=f"par_agg_w{workers}",
            )


@test_case(
    id="t1_f11_04_pg_group_by_parallel_having_order",
    tier=1,
    feature="F11",
    description="Parallel GROUP BY with COUNT, SUM, AVG, MIN, MAX, HAVING count(*) > 5, ORDER BY LIMIT matches PG oracle",
)
def t1_f11_04_pg_group_by_parallel_having_order(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "par_gb_src",
        "grp integer, v bigint",
        "(i % 80)::integer, (i * 3 - 500)::bigint",
        1,
        20_000,
    )
    lname = ctx.lamina_name("par_gb")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"""
        SELECT grp, count(*) AS cnt, sum(v) AS sm, avg(v) AS av, min(v) AS mn, max(v) AS mx
        FROM {lname}
        GROUP BY grp
        HAVING count(*) > 5
        ORDER BY grp ASC
        LIMIT 50
        """,
        """
        SELECT grp, count(*) AS cnt, sum(v) AS sm, avg(v) AS av, min(v) AS mn, max(v) AS mx
        FROM par_gb_src
        GROUP BY grp
        HAVING count(*) > 5
        ORDER BY grp ASC
        LIMIT 50
        """,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("grp", "cnt", "sm", "mn", "mx"),
        float_cols=("av",),
        context="par_gb_having",
    )


@test_case(
    id="t1_f11_05_pg_count_distinct_and_avg_length_utf8",
    tier=1,
    feature="F11",
    description="Parallel COUNT(DISTINCT int), COUNT(DISTINCT text), AVG(length(s)), and AVG(octet_length(s)) match PG oracle",
)
def t1_f11_05_pg_count_distinct_and_avg_length_utf8(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "dist_len_src",
        "k integer, s text",
        """
        (i % 120)::integer,
        CASE
            WHEN i % 50 = 0 THEN NULL
            WHEN i % 50 = 1 THEN ''
            ELSE 'café🚀_' || (i % 40)::text
        END
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("dist_len")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(DISTINCT k) AS dk, count(DISTINCT s) AS ds, avg(length(s)) AS clen, avg(octet_length(s)) AS blen FROM {lname}",
        "SELECT count(DISTINCT k) AS dk, count(DISTINCT s) AS ds, avg(length(s)) AS clen, avg(octet_length(s)) AS blen FROM dist_len_src",
        schema=ctx.schema_name,
        int_cols=("dk", "ds"),
        float_cols=("clen", "blen"),
        context="count_distinct_avg_len",
    )


# ===========================================================================
# F12: RLE / fast scans & from_utf8_unchecked UTF-8 safety (5 tests)
# ===========================================================================


@test_case(
    id="t1_f12_01_scan_nonempty_varint_equiv",
    tier=1,
    feature="F12",
    description="scan_nonempty_varint returns exact non-empty row indices equivalent to full varint UTF-8 decode",
)
def t1_f12_01_scan_nonempty_varint_equiv(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::codec::scan_nonempty_varint;
use lamina_core::writer_core::encode_utf8_plain_granule;

#[test]
fn scan_nonempty_varint_matches_full_decode() {
    let long_s = "x".repeat(200);
    let rows = vec![
        Some(""),
        Some("a"),
        Some(""),
        Some(long_s.as_str()),
        Some("verus_🚀"),
        Some(""),
    ];
    let mut gbuf = Vec::new();
    let mut vbuf = Vec::new();
    let mut obuf = Vec::new();
    let mut bbuf = Vec::new();
    let (_zm, null_cnt, _max_len) = encode_utf8_plain_granule(
        rows.len(),
        |i| rows[i],
        &mut gbuf,
        &mut vbuf,
        &mut obuf,
        &mut bbuf,
        None,
    )
    .unwrap();
    assert_eq!(null_cnt, 0);

    let mut out = Vec::new();
    assert!(scan_nonempty_varint(&gbuf, rows.len(), &mut out));
    let expected: Vec<u16> = rows
        .iter()
        .enumerate()
        .filter_map(|(idx, s)| if !s.unwrap().is_empty() { Some(idx as u16) } else { None })
        .collect();
    assert_eq!(out, expected);
}
"""
    res = run_lamina_core_consumer_test("t1_f12_01", rust_src)
    assert res.ok


@test_case(
    id="t1_f12_02_empty_run16_rle_collapsing_equiv",
    tier=1,
    feature="F12",
    description="push_empty_run16 collapses contiguous identical (k0, k1) pairs and preserves exact total counts",
)
def t1_f12_02_empty_run16_rle_collapsing_equiv(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use std::collections::BTreeMap;
use lamina_core::agg::{push_empty_run16, EmptyRun16};

#[test]
fn empty_run16_collapsing() {
    let stream = [
        (10i64, 1i32),
        (10, 1),
        (10, 1),
        (10, 2),
        (20, 1),
        (20, 1),
        (10, 1),
    ];
    let mut prev: Option<EmptyRun16> = None;
    let mut runs = Vec::new();
    for &(k0, k1) in &stream {
        push_empty_run16(&mut prev, k0, k1, |r| runs.push(r));
    }
    if let Some(last) = prev {
        runs.push(last);
    }
    assert_eq!(runs.len(), 4);

    let mut collapsed_counts: BTreeMap<(i64, i32), u32> = BTreeMap::new();
    for r in runs {
        *collapsed_counts.entry((r.k0, r.k1)).or_default() += r.cnt;
    }
    let mut raw_counts: BTreeMap<(i64, i32), u32> = BTreeMap::new();
    for &pair in &stream {
        *raw_counts.entry(pair).or_default() += 1;
    }
    assert_eq!(collapsed_counts, raw_counts);
}
"""
    res = run_lamina_core_consumer_test("t1_f12_02", rust_src)
    assert res.ok


@test_case(
    id="t1_f12_03_utf8_char_len_ascii_and_multibyte",
    tier=1,
    feature="F12",
    description="utf8_char_len equals str::chars().count() across empty, ASCII, 2-byte, 3-byte, and 4-byte UTF-8",
)
def t1_f12_03_utf8_char_len_ascii_and_multibyte(_ctx: VerusTestContext) -> None:
    rust_src = r"""
use lamina_core::agg::utf8_char_len;

#[test]
fn utf8_char_len_matches_chars_count() {
    let samples = [
        "",
        "plain_ascii_string_1234567890",
        "café",
        "€100",
        "🚀🔥λ東京",
        "mix_ascii_é_€_🚀_end",
    ];
    for s in samples {
        assert_eq!(utf8_char_len(s.as_bytes()), s.chars().count());
    }
}
"""
    res = run_lamina_core_consumer_test("t1_f12_03", rust_src)
    assert res.ok


@test_case(
    id="t1_f12_04_pg_nonempty_utf8_and_empty_run16_group_by",
    tier=1,
    feature="F12",
    description="Null-free Plain UTF-8 column with repeated empty strings exercises non-empty fast scan and EmptyRun16 GROUP BY matching PG oracle",
)
def t1_f12_04_pg_nonempty_utf8_and_empty_run16_group_by(ctx: VerusTestContext) -> None:
    # 70,000 rows: 20,000 '' and 50,000 unique >=24B strings => Plain encoding + len subcol
    q = _make_source_table_from_series(
        ctx,
        "fast_scan_src",
        "user_id bigint, event_time timestamp, referer text",
        """
        ((i - 1) / 500)::bigint,
        ('2025-05-01 00:00:00'::timestamp + (((i - 1) / 100)::int || ' minutes')::interval),
        CASE
            WHEN i % 7 < 2 THEN ''
            ELSE 'https://ref-λ-' || lpad(i::text, 16, '0') || '.org'
        END
        """,
        1,
        70_000,
    )
    lname = ctx.lamina_name("fast_scan")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    parts = get_parts(ctx.cfg, lname)
    info = inspect_part_dir(resolve_part_dir(ctx.cfg, parts[0]["rel_path"]))
    ref_col = [c for c in info["meta"]["columns"] if c["name"] == "referer"][0]
    assert ref_col["encoding"] == "Plain", f"Expected Plain encoding: {ref_col}"

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT count(*) AS cnt FROM {lname} WHERE referer <> ''",
        "SELECT count(*) AS cnt FROM fast_scan_src WHERE referer <> ''",
        schema=ctx.schema_name,
        int_cols=("cnt",),
        context="nonempty_fast_scan",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"""
        SELECT user_id, date_trunc('minute', event_time) AS m, referer, count(*) AS c
        FROM {lname}
        GROUP BY user_id, date_trunc('minute', event_time), referer
        ORDER BY c DESC, user_id ASC, m ASC, referer ASC
        LIMIT 20
        """,
        """
        SELECT user_id, date_trunc('minute', event_time) AS m, referer, count(*) AS c
        FROM fast_scan_src
        GROUP BY user_id, date_trunc('minute', event_time), referer
        ORDER BY c DESC, user_id ASC, m ASC, referer ASC
        LIMIT 20
        """,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("user_id", "c"),
        timestamp_cols=("m",),
        context="empty_run16_groupby",
    )


@test_case(
    id="t1_f12_05_pg_regexp_replace_utf8_group_by",
    tier=1,
    feature="F12",
    description="GROUP BY regexp_replace and AVG(octet_length) on multibyte UTF-8 URLs match PG oracle",
)
def t1_f12_05_pg_regexp_replace_utf8_group_by(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "regexp_utf8_src",
        "id bigint, url text",
        """
        i::bigint,
        CASE (i % 3)
            WHEN 0 THEN 'https://www.exámple.org/🚀/item_' || i::text
            WHEN 1 THEN 'http://sub.dömain.net/λ/path_' || i::text
            ELSE 'https://docs.lamina.io/page_' || i::text
        END
        """,
        1,
        20_000,
    )
    lname = ctx.lamina_name("regexp_utf8")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"""
        SELECT regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host,
               count(*) AS cnt,
               avg(octet_length(url)) AS blen
        FROM {lname}
        GROUP BY regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1')
        ORDER BY host ASC
        """,
        """
        SELECT regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS host,
               count(*) AS cnt,
               avg(octet_length(url)) AS blen
        FROM regexp_utf8_src
        GROUP BY regexp_replace(url, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1')
        ORDER BY host ASC
        """,
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("cnt",),
        float_cols=("blen",),
        context="regexp_replace_utf8",
    )


# ===========================================================================
# F13: Reconciliation & transactional part-lifecycle protocol (5 tests)
# ===========================================================================


@test_case(
    id="t1_f13_01_convert_rollback_and_cleanup",
    tier=1,
    feature="F13",
    description="Rolling back convert_table leaves zero lamina.tables entries, triggers, or delta tables",
)
def t1_f13_01_convert_rollback_and_cleanup(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "rb_src",
        "id bigint, val text",
        "i::bigint, 'v_' || i::text",
        1,
        50,
    )
    lname = ctx.lamina_name("rb_tbl")
    with ctx.open_session() as sess:
        sess.execute(
            f"""
            BEGIN;
            SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});
            ROLLBACK;
            """
        )
    assert get_table_meta(ctx.cfg, lname) is None
    assert list_source_triggers(ctx.cfg, q) == []


@test_case(
    id="t1_f13_02_insert_delta_flush_reconcile",
    tier=1,
    feature="F13",
    description="INSERT buffers in delta table and reconcile_table incrementally flushes new part matching PG oracle",
)
def t1_f13_02_insert_delta_flush_reconcile(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "inc_src",
        "id bigint, grp integer, val bigint",
        "i::bigint, (i % 5)::integer, (i * 10)::bigint",
        1,
        100,
    )
    lname = ctx.lamina_name("inc_tbl")
    ctx.exec_sql(
        f"SELECT lamina.convert_table_sorted({sql_literal(q)}::regclass, {sql_literal(lname)}, ARRAY['id']);"
    )
    meta = get_table_meta(ctx.cfg, lname)
    assert meta is not None
    tid = int(meta["id"])
    assert len(list_source_triggers(ctx.cfg, q)) >= 2

    ctx.exec_sql(
        f"INSERT INTO {q} SELECT i::bigint, (i % 5)::integer, (i * 10)::bigint FROM generate_series(101, 125) AS g(i);"
    )
    sync_before = get_sync_state(ctx.cfg, lname)
    assert sync_before is not None
    assert sync_before["pending_inserts"] == 25
    assert sync_before["needs_rebuild"] is False
    assert get_delta_row_count(ctx.cfg, lname) == 25

    res = ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert int(res.stdout.strip()) == 125

    sync_after = get_sync_state(ctx.cfg, lname)
    assert sync_after is not None
    assert sync_after["pending_inserts"] == 0
    assert get_delta_row_count(ctx.cfg, lname) == 0

    parts = get_parts(ctx.cfg, lname)
    assert len(parts) == 2
    assert [p["part_id"] for p in parts] == list_on_disk_part_ids(ctx.cfg, tid)

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, grp, val FROM {lname} ORDER BY id",
        "SELECT id, grp, val FROM inc_src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "grp", "val"),
        context="reconcile_incremental_flush",
    )


@test_case(
    id="t1_f13_03_update_delete_truncate_rebuild",
    tier=1,
    feature="F13",
    description="UPDATE, DELETE, and TRUNCATE mark needs_rebuild and reconcile_table swaps to monotonic part_ids matching heap",
)
def t1_f13_03_update_delete_truncate_rebuild(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "mut_src",
        "id bigint, val integer",
        "i::bigint, i::integer",
        1,
        100,
    )
    lname = ctx.lamina_name("mut_tbl")
    ctx.exec_sql(
        f"SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});"
    )
    tid = int(get_table_meta(ctx.cfg, lname)["id"])
    old_part_ids = [p["part_id"] for p in get_parts(ctx.cfg, lname)]

    ctx.exec_sql(
        f"""
        UPDATE {q} SET val = val + 1000 WHERE id <= 10;
        DELETE FROM {q} WHERE id > 90;
        """
    )
    sync_dirty = get_sync_state(ctx.cfg, lname)
    assert sync_dirty is not None and sync_dirty["needs_rebuild"] is True

    res = ctx.exec_sql(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert int(res.stdout.strip()) == 90
    sync_clean = get_sync_state(ctx.cfg, lname)
    assert sync_clean is not None and sync_clean["needs_rebuild"] is False

    new_parts = get_parts(ctx.cfg, lname)
    assert len(new_parts) == 1
    assert new_parts[0]["part_id"] > max(old_part_ids)
    assert list_on_disk_part_ids(ctx.cfg, tid) == [new_parts[0]["part_id"]]

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, val FROM {lname} ORDER BY id",
        "SELECT id, val FROM mut_src ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "val"),
        context="reconcile_after_update_delete",
    )

    ctx.exec_sql(
        f"""
        TRUNCATE {q};
        SELECT lamina.reconcile_table({sql_literal(lname)});
        """
    )
    assert get_table_meta(ctx.cfg, lname)["row_count"] == 0
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS cnt FROM {lname}") == [{"cnt": 0}]


@test_case(
    id="t1_f13_04_append_table_and_compact_table",
    tier=1,
    feature="F13",
    description="append_table adds a part and drops staging table; compact_table consolidates parts with monotonic part_id",
)
def t1_f13_04_append_table_and_compact_table(ctx: VerusTestContext) -> None:
    q = _make_source_table_from_series(
        ctx,
        "base_app_src",
        "id bigint, v integer",
        "i::bigint, i::integer",
        1,
        50,
    )
    q_stg = _make_source_table_from_series(
        ctx,
        "stg_app_src",
        "id bigint, v integer",
        "i::bigint, i::integer",
        51,
        100,
    )
    q_stg_copy = _make_source_table_from_series(
        ctx,
        "stg_app_copy",
        "id bigint, v integer",
        "i::bigint, i::integer",
        51,
        100,
    )
    lname = ctx.lamina_name("app_cmp")
    ctx.exec_sql(
        f"""
        SELECT lamina.convert_table({sql_literal(q)}::regclass, {sql_literal(lname)});
        SELECT lamina.append_table({sql_literal(q_stg)}::regclass, {sql_literal(lname)}, 'drop');
        """
    )
    exists_res = ctx.exec_sql(
        f"SELECT to_regclass({sql_literal(q_stg)}) IS NULL;"
    )
    assert exists_res.stdout.strip() == "t", "append_table('drop') must drop staging table"
    assert query_lamina(ctx.cfg, f"SELECT count(*) AS cnt FROM {lname}") == [{"cnt": 100}]

    parts_before = get_parts(ctx.cfg, lname)
    assert len(parts_before) == 2
    max_before = max(p["part_id"] for p in parts_before)

    res = ctx.exec_sql(f"SELECT lamina.compact_table({sql_literal(lname)});")
    assert int(res.stdout.strip()) == 100  # 50 linked heap + 50 appended rows preserved

    parts_after = get_parts(ctx.cfg, lname)
    assert len(parts_after) == 2
    assert any(p["part_id"] > max_before for p in parts_after)
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id, v FROM {lname} ORDER BY id",
        f"SELECT id, v FROM base_app_src UNION ALL SELECT id, v FROM {q_stg_copy} ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id", "v"),
        context="compact_table_parity",
    )


@test_case(
    id="t1_f13_05_reconcile_all_and_delete_cleanup",
    tier=1,
    feature="F13",
    description="reconcile_all flushes multiple dirty tables and DELETE FROM lamina.tables cleans triggers, delta tables, and disk dirs",
)
def t1_f13_05_reconcile_all_and_delete_cleanup(ctx: VerusTestContext) -> None:
    q1 = _make_source_table_from_series(ctx, "ra_src1", "id bigint", "i::bigint", 1, 20)
    q2 = _make_source_table_from_series(ctx, "ra_src2", "id bigint", "i::bigint", 1, 30)
    l1 = ctx.lamina_name("ra_1")
    l2 = ctx.lamina_name("ra_2")
    ctx.exec_sql(
        f"""
        SELECT lamina.convert_table({sql_literal(q1)}::regclass, {sql_literal(l1)});
        SELECT lamina.convert_table({sql_literal(q2)}::regclass, {sql_literal(l2)});
        INSERT INTO {q1} VALUES (21), (22);
        INSERT INTO {q2} VALUES (31);
        """
    )
    tid1 = int(get_table_meta(ctx.cfg, l1)["id"])
    storage_dir1 = table_storage_dir(ctx.cfg, tid1)
    assert storage_dir1.is_dir()

    reconciled = ctx.exec_sql("SELECT lamina.reconcile_all();")
    assert int(reconciled.stdout.strip()) >= 2

    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id FROM {l1} ORDER BY id",
        "SELECT id FROM ra_src1 ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="reconcile_all_t1",
    )
    assert_lamina_matches_oracle(
        ctx.cfg,
        f"SELECT id FROM {l2} ORDER BY id",
        "SELECT id FROM ra_src2 ORDER BY id",
        schema=ctx.schema_name,
        ordered=True,
        int_cols=("id",),
        context="reconcile_all_t2",
    )

    ctx.exec_sql(f"DELETE FROM lamina.tables WHERE name = {sql_literal(l1)};")
    assert get_table_meta(ctx.cfg, l1) is None
    assert list_source_triggers(ctx.cfg, q1) == []
    assert not storage_dir1.exists(), f"Expected disk dir {storage_dir1} to be removed on commit"
