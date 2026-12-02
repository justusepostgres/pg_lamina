#!/usr/bin/env python3
"""Two-session decoded-selection visibility across replacement and append commits."""
import argparse
import importlib.util
import json
import os
from pathlib import Path

spec = importlib.util.spec_from_file_location('persistent', Path(__file__).with_name('persistent-compare.py'))
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)
# Permit an isolated builder cluster as well as scripts/test.sh's local cluster.
persistent.ENV.update({key: os.environ[key] for key in ('PGHOST', 'PGPORT', 'PGUSER') if key in os.environ})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--database', default='pg_lamina_test')
    args = parser.parse_args()
    reader, writer = persistent.Postgres(args.database), persistent.Postgres(args.database)
    names = "('decoded_snapshot_a','decoded_snapshot_b','decoded_snapshot_target')"
    sql = "SELECT count(*) n,sum(k) s,min(payload) m FROM decoded_snapshot_target WHERE id%4096=0 OR id=131073"
    checks = []
    owned = False

    def expected(source):
        return json.loads(writer.query("SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) FROM ("
            "SELECT count(*) n,sum(k) s,min(payload) m FROM (" + source + ") s "
            "WHERE id%4096=0 OR id=131073) t"))

    def check(rows, phase, warm=False):
        import re
        files = int(reader.query("SELECT count(*) FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='decoded_snapshot_target')"))
        for iteration in range(3):
            p = json.loads(reader.query('SELECT lamina.profile_query(' + persistent.literal(sql) + ')'))
            assert p['rows'] == rows, (phase, iteration, p)
            hits = [int(n) for n in re.findall(r'decoded_hit_files=(\d+)', p.get('execution_plan') or '')]
            if iteration == 2:
                assert hits == [files], (phase, files, p)
            checks.append({'phase': phase, 'iteration': iteration, 'decoded_hit_files': hits,
                           'rows': p['rows'], 'cache': p['cache_usage']['decoded_selections']})

    def replace(source):
        writer.query("UPDATE lamina.segments dst SET data=src.data FROM lamina.segments src "
            "WHERE dst.table_id=(SELECT id FROM lamina.tables WHERE name='decoded_snapshot_target') "
            "AND src.table_id=(SELECT id FROM lamina.tables WHERE name=" + persistent.literal(source) + ") "
            "AND src.ordinal=dst.ordinal")

    try:
        assert writer.query('SELECT count(*) FROM lamina.tables WHERE name IN ' + names) == '0'
        def heap(name, key_base, value_base):
            return (f"CREATE TABLE {name} AS SELECT i::bigint id, "
                f"CASE WHEN i=131073 THEN {key_base}::bigint WHEN i%19=0 THEN NULL "
                f"WHEN i%10=0 THEN {key_base}::bigint ELSE i+{key_base}::bigint END k, "
                f"CASE WHEN i=131073 OR i%10=0 THEN {value_base}::bigint "
                f"ELSE (i%13)+{value_base}::bigint END v, "
                f"repeat('payload-{value_base}-',20)||i::text AS payload FROM generate_series(1,131073) i; ")
        writer.query("BEGIN; SET LOCAL statement_timeout='60s'; "
            + heap('decoded_snapshot_heap_a', 0, 0)
            + heap('decoded_snapshot_heap_b', 1000000, 100)
            + "CREATE TABLE decoded_snapshot_source_a AS TABLE decoded_snapshot_heap_a; "
            "CREATE TABLE decoded_snapshot_source_b AS TABLE decoded_snapshot_heap_b; "
            "CREATE TABLE decoded_snapshot_source_target AS TABLE decoded_snapshot_heap_a; "
            "SELECT lamina.convert_table('decoded_snapshot_source_a','decoded_snapshot_a'); "
            "SELECT lamina.convert_table('decoded_snapshot_source_b','decoded_snapshot_b'); "
            "SELECT lamina.convert_table('decoded_snapshot_source_target','decoded_snapshot_target'); COMMIT")
        owned = True
        old = expected('SELECT * FROM decoded_snapshot_heap_a')
        new = expected('SELECT * FROM decoded_snapshot_heap_b')
        appended = expected('SELECT * FROM decoded_snapshot_heap_b UNION ALL SELECT * FROM decoded_snapshot_heap_b WHERE id=131073')
        assert old != new and new != appended
        reader.query("LOAD 'pg_lamina'; SET statement_timeout='30s'; "
            "SET lamina.decoded_selection_cache=on; SET lamina.profile_execution=on; SET lamina.physical_plan_cache=on; "
            "SET lamina.row_selection_cache=on; SET lamina.condition_cache=on; SET lamina.condition_count_cache=on")
        check(old, 'initial')
        check(old, 'initial_warm', True)
        reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        check(old, 'repeatable_read_established', True)
        writer.query('BEGIN')
        replace('decoded_snapshot_b')
        check(old, 'writer_uncommitted', True)
        writer.query('COMMIT')
        check(old, 'writer_committed_old_snapshot', True)
        reader.query('COMMIT')
        check(new, 'replacement_visible')
        check(new, 'replacement_warm', True)
        # Same-session changes invalidate the catalog, and rollback rebinds it.
        reader.query("BEGIN; UPDATE lamina.segments dst SET data=src.data FROM lamina.segments src "
            "WHERE dst.table_id=(SELECT id FROM lamina.tables WHERE name='decoded_snapshot_target') "
            "AND src.table_id=(SELECT id FROM lamina.tables WHERE name='decoded_snapshot_a') AND dst.ordinal=src.ordinal")
        check(old, 'own_update')
        check(old, 'own_update_warm', True)
        reader.query('ROLLBACK')
        check(new, 'rollback')
        check(new, 'rollback_warm', True)
        reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        check(new, 'before_append', True)
        writer.query("INSERT INTO lamina.segments(table_id,ordinal,data) "
            "SELECT (SELECT id FROM lamina.tables WHERE name='decoded_snapshot_target'),2,data "
            "FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='decoded_snapshot_b') AND ordinal=1")
        check(new, 'append_committed_old_snapshot', True)
        reader.query('COMMIT')
        check(appended, 'append_visible')
        check(appended, 'append_warm', True)
        # Reusing a logical table name must not reuse an old physical file list.
        writer.query("BEGIN; DELETE FROM lamina.tables WHERE name='decoded_snapshot_target'; "
            "DROP TABLE IF EXISTS decoded_snapshot_source_target; "
            "CREATE TABLE decoded_snapshot_source_target AS TABLE decoded_snapshot_heap_a; "
            "SELECT lamina.convert_table('decoded_snapshot_source_target','decoded_snapshot_target'); COMMIT")
        check(old, 'recreated')
        check(old, 'recreated_warm', True)
        print(json.dumps({'status': 'passed', 'checks': checks,
            'scope': 'Two live sessions with interleaved commits and retained repeatable-read snapshots; not overlapping-statement stress or crash durability.'}))
    finally:
        try:
            reader.query('ROLLBACK')
            writer.query('ROLLBACK')
            if owned:
                writer.query('DELETE FROM lamina.tables WHERE name IN ' + names)
                writer.query('DROP TABLE IF EXISTS decoded_snapshot_heap_a,decoded_snapshot_heap_b,decoded_snapshot_source_a,decoded_snapshot_source_b,decoded_snapshot_source_target')
        finally:
            reader.close()
            writer.close()


if __name__ == '__main__':
    main()
