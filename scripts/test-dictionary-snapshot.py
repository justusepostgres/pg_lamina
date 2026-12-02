#!/usr/bin/env python3
"""Two-session dictionary-cache visibility across replacement and append commits."""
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
    names = "('dict_snapshot_a','dict_snapshot_b','dict_snapshot_target')"
    sql = "SELECT category,COUNT(*) AS n,SUM(id) AS total FROM dict_snapshot_target WHERE url LIKE '%needle%' GROUP BY category ORDER BY category"
    checks = []
    owned = False

    def expected(source):
        return json.loads(writer.query("SELECT jsonb_agg(to_jsonb(t) ORDER BY category) FROM ("
            "SELECT category,count(*) AS n,sum(id) AS total FROM (" + source + ") s "
            "WHERE url LIKE '%needle%' GROUP BY category) t"))

    def check(rows, phase, warm=False):
        p = json.loads(reader.query('SELECT lamina.profile_query(' + persistent.literal(sql) + ')'))
        assert p['rows'] == rows, (phase, p)
        if warm:
            assert p['physical_plan_cache']['hit'], (phase, p)
            d = p['cache_usage']['dictionary_filter']
            assert d['files'] > 0 and d['predicate']['dictionary_calls'] > 0, (phase, p)
        checks.append({'phase': phase, 'physical_hit': p['physical_plan_cache']['hit'],
                       'dictionary': p['cache_usage']['dictionary_filter'], 'rows': p['rows']})

    def replace(source):
        writer.query("UPDATE lamina.segments dst SET data=src.data FROM lamina.segments src "
            "WHERE dst.table_id=(SELECT id FROM lamina.tables WHERE name='dict_snapshot_target') "
            "AND src.table_id=(SELECT id FROM lamina.tables WHERE name=" + persistent.literal(source) + ") "
            "AND src.ordinal=dst.ordinal")

    try:
        assert writer.query('SELECT count(*) FROM lamina.tables WHERE name IN ' + names) == '0'
        writer.query("BEGIN; SET LOCAL statement_timeout='60s'; "
            "CREATE TABLE dict_snapshot_heap_a AS SELECT i::bigint id, "
            "CASE WHEN i%7=0 THEN NULL WHEN i%3=0 THEN 'needle 東京' ELSE 'plain' END::text url, "
            "('old-'||(i%3))::text category FROM generate_series(1,131073) i; "
            "CREATE TABLE dict_snapshot_heap_b AS SELECT i::bigint id, "
            "CASE WHEN i%11=0 THEN NULL WHEN i%5=0 THEN 'needle 東京' ELSE 'plain' END::text url, "
            "('new-'||(i%5))::text category FROM generate_series(1,131073) i; "
            "CREATE TABLE dict_snapshot_source_a AS TABLE dict_snapshot_heap_a; "
            "CREATE TABLE dict_snapshot_source_b AS TABLE dict_snapshot_heap_b; "
            "CREATE TABLE dict_snapshot_source_target AS TABLE dict_snapshot_heap_a; "
            "SELECT lamina.convert_table('dict_snapshot_source_a','dict_snapshot_a'); "
            "SELECT lamina.convert_table('dict_snapshot_source_b','dict_snapshot_b'); "
            "SELECT lamina.convert_table('dict_snapshot_source_target','dict_snapshot_target'); COMMIT")
        owned = True
        old = expected('SELECT * FROM dict_snapshot_heap_a')
        new = expected('SELECT * FROM dict_snapshot_heap_b')
        appended = expected('SELECT * FROM dict_snapshot_heap_b UNION ALL SELECT * FROM dict_snapshot_heap_b WHERE id<=131072')
        assert old != new and new != appended
        reader.query("LOAD 'pg_lamina'; SET statement_timeout='30s'; "
            "SET lamina.dictionary_filter=on; SET lamina.physical_plan_cache=on; "
            "SET lamina.row_selection_cache=on; SET lamina.condition_cache=on; SET lamina.condition_count_cache=on")
        check(old, 'initial')
        check(old, 'initial_warm', True)
        reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        check(old, 'repeatable_read_established', True)
        writer.query('BEGIN')
        replace('dict_snapshot_b')
        check(old, 'writer_uncommitted', True)
        writer.query('COMMIT')
        check(old, 'writer_committed_old_snapshot', True)
        reader.query('COMMIT')
        check(new, 'replacement_visible')
        check(new, 'replacement_warm', True)
        # Same-session changes invalidate the catalog, and rollback rebinds it.
        reader.query("BEGIN; UPDATE lamina.segments SET data=data WHERE table_id=(SELECT id FROM lamina.tables WHERE name='dict_snapshot_target')")
        check(new, 'own_update')
        check(new, 'own_update_warm', True)
        reader.query('ROLLBACK')
        check(new, 'rollback')
        check(new, 'rollback_warm', True)
        reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ')
        check(new, 'before_append', True)
        writer.query("INSERT INTO lamina.segments(table_id,ordinal,data) "
            "SELECT (SELECT id FROM lamina.tables WHERE name='dict_snapshot_target'),2,data "
            "FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='dict_snapshot_b') AND ordinal=0")
        check(new, 'append_committed_old_snapshot', True)
        reader.query('COMMIT')
        check(appended, 'append_visible')
        check(appended, 'append_warm', True)
        # Reusing a logical table name must not reuse an old physical file list.
        writer.query("BEGIN; DELETE FROM lamina.tables WHERE name='dict_snapshot_target'; "
            "DROP TABLE IF EXISTS dict_snapshot_source_target; "
            "CREATE TABLE dict_snapshot_source_target AS TABLE dict_snapshot_heap_a; "
            "SELECT lamina.convert_table('dict_snapshot_source_target','dict_snapshot_target'); COMMIT")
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
                writer.query('DROP TABLE IF EXISTS dict_snapshot_heap_a,dict_snapshot_heap_b,dict_snapshot_source_a,dict_snapshot_source_b,dict_snapshot_source_target')
        finally:
            reader.close()
            writer.close()


if __name__ == '__main__':
    main()
