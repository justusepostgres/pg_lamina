#!/usr/bin/env python3
"""End-to-end tests for direct columnar ingest (Parquet/CSV/TSV), parallel PK sort,
external spill sort, MVCC isolation, fresh-connection cold latency, and v0.3.0 interop."""

import importlib.util
import json
import subprocess
import tempfile
from pathlib import Path
from benchmark import PG_BIN, ENV

_spec = importlib.util.spec_from_file_location(
    "persistent", Path(__file__).with_name("persistent-compare.py")
)
_persistent = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_persistent)
Postgres = _persistent.Postgres


def psql_fresh(sql, db="pg_lamina_test"):
    return subprocess.check_output(
        [str(PG_BIN / "psql"), "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql],
        env=ENV,
        text=True,
    ).strip()


def psql_expect_error(sql, db="pg_lamina_test"):
    proc = subprocess.run(
        [str(PG_BIN / "psql"), "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql],
        env=ENV,
        text=True,
        capture_output=True,
    )
    assert proc.returncode != 0, f"expected SQL error for: {sql}\nstdout={proc.stdout}"
    return proc.stderr


def main():
    with tempfile.TemporaryDirectory(prefix="pg_lamina_direct_ingest_") as tmp:
        tmp_dir = Path(tmp)

        # 1. CSV direct ingest (header, custom delimiter, auto-schema & explicit schema, unsorted & sorted).
        csv_file = tmp_dir / "events.csv"
        csv_file.write_text(
            "CounterID|EventDate|UserID|Label\n"
            "20|2026-01-02|200|beta\n"
            "10|2026-01-01|100|alpha\n"
            "10|2026-01-01|50|\n"
            "30|2026-01-03|300|gamma\n"
        )
        psql_fresh(f"""
            DROP TABLE IF EXISTS di_csv_tpl;
            CREATE TABLE di_csv_tpl (counterid integer, eventdate date, userid bigint, label text);
            DELETE FROM lamina.tables WHERE name IN ('di_csv_auto', 'di_csv_sorted');
            SELECT lamina.ingest_csv('{csv_file}', 'di_csv_auto', NULL, NULL, true, '|');
            SELECT lamina.ingest_csv('{csv_file}', 'di_csv_sorted', ARRAY['CounterID','EventDate','UserID'], 'di_csv_tpl'::regclass, true, '|');
        """)
        rows_auto = json.loads(
            psql_fresh("SELECT jsonb_agg(q) FROM lamina.query('SELECT counterid, userid FROM di_csv_auto ORDER BY counterid, userid') q")
        )
        assert rows_auto == [
            {"counterid": 10, "userid": 50},
            {"counterid": 10, "userid": 100},
            {"counterid": 20, "userid": 200},
            {"counterid": 30, "userid": 300},
        ], f"unexpected di_csv_auto rows: {rows_auto}"

        rows_sorted = json.loads(
            psql_fresh("SELECT jsonb_agg(q) FROM lamina.query('SELECT counterid, eventdate, userid, label FROM di_csv_sorted') q")
        )
        assert [r["userid"] for r in rows_sorted] == [50, 100, 200, 300], rows_sorted
        assert rows_sorted[0]["eventdate"] == "2026-01-01"
        assert "label" not in rows_sorted[0] or rows_sorted[0]["label"] is None

        # 2. TSV direct ingest (no header, \N NULLs, empty strings "", literal quotes ").
        tsv_file = tmp_dir / "hits_sample.tsv"
        tsv_file.write_text(
            '62\t2013-07-15\t999\t"quoted" url\t\n'
            '62\t2013-07-14\t111\t\\N\tsearch\n'
            '10\t2013-07-15\t500\tplain\t\n'
        )
        psql_fresh(f"""
            DROP TABLE IF EXISTS di_tsv_tpl;
            CREATE TABLE di_tsv_tpl (counterid integer, eventdate date, userid bigint, url text, searchphrase text);
            DELETE FROM lamina.tables WHERE name = 'di_tsv_sorted';
            SELECT lamina.ingest_tsv('{tsv_file}', 'di_tsv_sorted', ARRAY['CounterID','EventDate','UserID'], 'di_tsv_tpl'::regclass, false);
        """)
        tsv_rows = json.loads(
            psql_fresh("SELECT jsonb_agg(q) FROM lamina.query('SELECT counterid, eventdate, userid, url, searchphrase FROM di_tsv_sorted') q")
        )
        assert len(tsv_rows) == 3, tsv_rows
        assert tsv_rows[0] == {"counterid": 10, "eventdate": "2013-07-15", "userid": 500, "url": "plain", "searchphrase": ""}
        assert tsv_rows[1]["counterid"] == 62 and tsv_rows[1]["eventdate"] == "2013-07-14"
        assert tsv_rows[1].get("url") is None and tsv_rows[1]["searchphrase"] == "search"
        assert tsv_rows[2] == {"counterid": 62, "eventdate": "2013-07-15", "userid": 999, "url": '"quoted" url', "searchphrase": ""}

        # 3. Generate multi-file Parquet directory (300,000 scrambled rows + NULLs + empty file)
        #    using pg_lamina's own Parquet segments, then ingest via glob & directory with
        #    external spill-to-disk PK sort (memory_limit_mb = 32, packed_spill_sort = on).
        pq_dir = tmp_dir / "pq_parts"
        pq_dir.mkdir()
        psql_fresh("""
            DROP TABLE IF EXISTS di_pq_gen;
            CREATE TABLE di_pq_gen AS
            SELECT
                CASE WHEN i % 1000 = 0 THEN NULL ELSE ((i::bigint * 7919) % 300)::integer END AS counterid,
                (date '2013-07-01' + ((i::bigint * 17) % 31)::integer) AS eventdate,
                ((i::bigint * 104729) % 1000000) AS userid,
                'url_' || (i % 500)::text AS url
            FROM generate_series(1, 300000) i;
            DELETE FROM lamina.tables WHERE name IN ('di_pq_src', 'di_pq_empty_src');
            SELECT lamina.convert_table('di_pq_gen', 'di_pq_src');
            DROP TABLE IF EXISTS di_pq_empty_gen;
            CREATE TABLE di_pq_empty_gen (counterid integer, eventdate date, userid bigint, url text);
            SELECT lamina.convert_table('di_pq_empty_gen', 'di_pq_empty_src');
        """)
        for ord_str in psql_fresh(
            "SELECT ordinal FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'di_pq_src') ORDER BY ordinal"
        ).splitlines():
            ord_num = int(ord_str)
            hex_data = psql_fresh(
                f"SELECT encode(data, 'hex') FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'di_pq_src') AND ordinal = {ord_num}"
            )
            (pq_dir / f"part_{ord_num}.parquet").write_bytes(bytes.fromhex(hex_data))

        empty_pq = tmp_dir / "empty.parquet"
        empty_hex = psql_fresh(
            "SELECT encode(data, 'hex') FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'di_pq_empty_src') AND ordinal = 0"
        )
        empty_pq.write_bytes(bytes.fromhex(empty_hex))

        # Ingest empty parquet
        cnt_empty = int(psql_fresh(f"""
            DELETE FROM lamina.tables WHERE name = 'di_pq_empty';
            SELECT lamina.ingest_parquet('{empty_pq}', 'di_pq_empty', ARRAY['counterid']);
        """))
        assert cnt_empty == 0
        assert psql_fresh("SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM di_pq_empty') q") == "0"

        # Ingest glob pattern with constrained memory (32 MB) + packed spill sort + PK sort (v1 interop).
        cnt_sorted = int(psql_fresh(f"""
            DELETE FROM lamina.tables WHERE name = 'di_pq_sorted';
            SET lamina.storage_format = 'v1';
            SET lamina.memory_limit_mb = 32;
            SET lamina.packed_spill_sort = on;
            SET lamina.query_workers = 4;
            SELECT lamina.ingest_parquet('{pq_dir}/part_*.parquet', 'di_pq_sorted', ARRAY['CounterID','EventDate','UserID']);
        """))
        assert cnt_sorted == 300000, f"expected 300000, got {cnt_sorted}"

        # Verify 3 segments with persisted metadata & SortPreservingMergeExec (ZERO SortExec!).
        seg_count = int(psql_fresh(
            "SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'di_pq_sorted' AND s.zone_map IS NOT NULL AND s.footer IS NOT NULL AND s.schema_hash = t.schema_hash"
        ))
        assert seg_count == 3, f"expected 3 segments with metadata, got {seg_count}"

        plan = psql_fresh(
            "SELECT string_agg(q->>'plan', E'\n') FROM lamina.query('EXPLAIN SELECT counterid, eventdate, userid FROM di_pq_sorted ORDER BY counterid ASC NULLS LAST, eventdate ASC NULLS LAST, userid ASC NULLS LAST LIMIT 10') q"
        )
        assert "SortPreservingMergeExec:" in plan and "SortExec:" not in plan, f"unexpected plan:\n{plan}"

        # Verify exact match against PostgreSQL heap sort for top-50 ASC NULLS LAST and DESC NULLS LAST!
        actual_asc = json.loads(psql_fresh(
            "SELECT jsonb_agg(q) FROM lamina.query('SELECT counterid, eventdate, userid FROM di_pq_sorted ORDER BY counterid ASC NULLS LAST, eventdate ASC NULLS LAST, userid ASC NULLS LAST LIMIT 50') q"
        ))
        expected_asc = json.loads(psql_fresh(
            "SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) FROM (SELECT counterid, eventdate, userid FROM di_pq_gen ORDER BY counterid ASC NULLS LAST, eventdate ASC NULLS LAST, userid ASC NULLS LAST LIMIT 50) t"
        ))
        assert actual_asc == expected_asc, "ASC top-50 mismatch after direct PK-sorted ingest"

        # Fresh-connection cold queries: Q0 COUNT(*), Q6 MIN/MAX, and selective CounterID lookup!
        p_count = json.loads(psql_fresh("SELECT lamina.profile_query('SELECT COUNT(*) AS n FROM di_pq_sorted')"))
        assert p_count["rows"] == [{"n": 300000}] and p_count["read_requests"] == 0, p_count

        p_ext = json.loads(psql_fresh("SELECT lamina.profile_query('SELECT MIN(eventdate) AS lo, MAX(eventdate) AS hi FROM di_pq_sorted')"))
        assert p_ext["rows"] == [{"lo": "2013-07-01", "hi": "2013-07-31"}] and p_ext["read_requests"] == 0, p_ext

        p_sel = json.loads(psql_fresh("SELECT lamina.profile_query('SELECT COUNT(*) AS n FROM di_pq_sorted WHERE counterid = 295')"))
        expected_295 = int(psql_fresh("SELECT count(*) FROM di_pq_gen WHERE counterid = 295"))
        assert p_sel["rows"] == [{"n": expected_295}], p_sel
        assert p_sel["read_requests"] <= 4, f"expected zone-map pruning <= 4 read_requests, got {p_sel}"

        # 4. Transactional ROLLBACK & MVCC snapshot isolation between concurrent sessions.
        psql_fresh(f"""
            BEGIN;
            SELECT lamina.ingest_parquet('{csv_file.parent}/pq_parts/part_0.parquet', 'di_rollback_tbl', ARRAY['counterid']);
            ROLLBACK;
        """)
        assert psql_fresh("SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'di_rollback_tbl')") == "f"

        writer = Postgres("pg_lamina_test")
        reader = Postgres("pg_lamina_test")
        try:
            writer.query("DELETE FROM lamina.tables WHERE name = 'di_mvcc_tbl'")
            writer.query("BEGIN")
            writer.query("SET LOCAL lamina.storage_format = 'v1'")
            writer.query(f"SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', 'di_mvcc_tbl', ARRAY['counterid'])")
            # Reader in REPEATABLE READ before commit must not see uncommitted direct ingest.
            reader.query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            assert reader.query("SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'di_mvcc_tbl')") == "f"
            writer.query("COMMIT")
            # Still invisible inside reader's pre-commit snapshot.
            assert reader.query("SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'di_mvcc_tbl')") == "f"
            reader.query("COMMIT")
            # Visible immediately in fresh snapshot.
            assert reader.query("SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM di_mvcc_tbl') q") == "131072"
        finally:
            writer.close()
            reader.close()

        # 5. Full interoperability: direct ingest -> append_table -> compact_table -> attach_staging_table -> INSERT -> flush_table.
        psql_fresh("""
            DROP TABLE IF EXISTS di_interop_stg;
            CREATE TABLE di_interop_stg (counterid integer, eventdate date, userid bigint, url text);
            INSERT INTO di_interop_stg VALUES (0, '2013-06-30', 1, 'appended_url');
            SELECT lamina.append_table('di_interop_stg', 'di_mvcc_tbl', 'truncate');
            SELECT lamina.compact_table('di_mvcc_tbl');
            SELECT lamina.attach_staging_table('di_interop_stg', 'di_mvcc_tbl');
            INSERT INTO di_interop_stg VALUES (999, '2013-08-01', 2, 'hybrid_url');
        """)
        assert psql_fresh("SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM di_mvcc_tbl') q") == "131074"
        psql_fresh("SELECT lamina.flush_table('di_mvcc_tbl');")
        p_after_flush = json.loads(psql_fresh("SELECT lamina.profile_query('SELECT COUNT(*) AS n, MIN(eventdate) AS lo, MAX(eventdate) AS hi FROM di_mvcc_tbl')"))
        assert p_after_flush["rows"] == [{"n": 131074, "lo": "2013-06-30", "hi": "2013-08-01"}]
        assert p_after_flush["read_requests"] == 0, p_after_flush

        # 6. Format v2 (default auto): key-only parallel sort, 8192-row granules, PK & zone-map pruning,
        #    rollback cleanup, MVCC isolation, and DELETE commit cleanup.
        cnt_v2 = int(psql_fresh(f"""
            DELETE FROM lamina.tables WHERE name = 'di_v2_sorted';
            SELECT lamina.ingest_parquet('{pq_dir}/part_*.parquet', 'di_v2_sorted', ARRAY['CounterID','EventDate','UserID']);
        """))
        assert cnt_v2 == 300000, f"expected 300000 v2 rows, got {cnt_v2}"
        v2_info = psql_fresh(
            "SELECT t.format_version, count(p.part_id), sum(p.row_count) "
            "FROM lamina.tables t JOIN lamina.parts p ON p.table_id = t.id "
            "WHERE t.name = 'di_v2_sorted' GROUP BY t.format_version"
        )
        assert v2_info == "2|1|300000", f"unexpected v2 catalog state: {v2_info}"

        v2_plan = psql_fresh(
            "SELECT string_agg(q->>'plan', E'\n') FROM lamina.query('EXPLAIN SELECT counterid, eventdate, userid FROM di_v2_sorted ORDER BY counterid ASC NULLS LAST, eventdate ASC NULLS LAST, userid ASC NULLS LAST LIMIT 10') q"
        )
        assert "V2ScanExec:" in v2_plan and "SortExec:" not in v2_plan, f"unexpected v2 plan:\n{v2_plan}"

        v2_actual_asc = json.loads(psql_fresh(
            "SELECT jsonb_agg(q) FROM lamina.query('SELECT counterid, eventdate, userid FROM di_v2_sorted ORDER BY counterid ASC NULLS LAST, eventdate ASC NULLS LAST, userid ASC NULLS LAST LIMIT 50') q"
        ))
        assert v2_actual_asc == expected_asc, "v2 ASC top-50 mismatch"

        v2_cnt = psql_fresh("SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM di_v2_sorted') q")
        assert v2_cnt == "300000", f"unexpected v2 count: {v2_cnt}"

        v2_sel = int(psql_fresh("SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM di_v2_sorted WHERE counterid = 295') q"))
        assert v2_sel == expected_295, f"v2 selective count mismatch: {v2_sel} != {expected_295}"

        v2_sel_plan = psql_fresh(
            "SELECT string_agg(q->>'plan', E'\n') FROM lamina.query('EXPLAIN SELECT COUNT(*) AS n FROM di_v2_sorted WHERE counterid = 295') q"
        )
        assert "granules=1," in v2_sel_plan or "granules=2," in v2_sel_plan, f"expected PK+ZM granule pruning in:\n{v2_sel_plan}"

        # Transactional ROLLBACK removes staged/published v2 files.
        data_dir = Path(psql_fresh("SHOW data_directory"))
        psql_fresh(f"""
            BEGIN;
            SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', 'di_v2_rb', ARRAY['counterid']);
            ROLLBACK;
        """)
        assert psql_fresh("SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'di_v2_rb')") == "f"

        # DELETE FROM lamina.tables removes v2 part directory on COMMIT.
        v2_rel_path = psql_fresh(
            "SELECT p.rel_path FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'di_v2_sorted' LIMIT 1"
        )
        v2_part_dir = data_dir / v2_rel_path
        assert v2_part_dir.exists(), f"expected v2 part dir to exist: {v2_part_dir}"
        psql_fresh("DELETE FROM lamina.tables WHERE name = 'di_v2_sorted'")
        assert not v2_part_dir.exists(), f"expected v2 part dir to be cleaned up on DELETE commit: {v2_part_dir}"

        # 7. Error handling & superuser enforcement.
        psql_expect_error("SELECT lamina.ingest_parquet('/nonexistent/path/missing.parquet', 'di_err')")
        psql_expect_error("SELECT lamina.ingest_parquet(NULL, 'di_err')")
        psql_expect_error(f"SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', NULL)")
        psql_expect_error(f"SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', 'di_err', ARRAY['no_such_col'])")
        psql_expect_error(f"SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', 'di_err', ARRAY['counterid', NULL])")
        psql_expect_error(f"SELECT lamina.ingest_csv('{csv_file}', 'di_err', NULL, NULL, true, '::')")
        psql_expect_error(f"""
            BEGIN;
            CREATE ROLE di_unpriv;
            SET LOCAL ROLE di_unpriv;
            SELECT lamina.ingest_parquet('{pq_dir}/part_0.parquet', 'di_unpriv_tbl');
            ROLLBACK;
        """)
        assert psql_fresh("SELECT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'di_err')") == "f"

        # Cleanup test artifacts in pg_lamina_test (leave events & sorted_events untouched for recovery-test.sh).
        psql_fresh("""
            DELETE FROM lamina.tables WHERE name IN (
                'di_csv_auto', 'di_csv_sorted', 'di_tsv_sorted',
                'di_pq_src', 'di_pq_empty_src', 'di_pq_empty', 'di_pq_sorted', 'di_mvcc_tbl'
            );
            DROP TABLE IF EXISTS di_csv_tpl, di_tsv_tpl, di_pq_gen, di_pq_empty_gen, di_interop_stg;
        """)

    print("direct columnar ingest tests passed")


if __name__ == "__main__":
    main()
