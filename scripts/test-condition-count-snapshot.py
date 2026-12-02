#!/usr/bin/env python3
"""Positive count observations must follow PostgreSQL catalog visibility."""
import importlib.util
import json
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'persistent', Path(__file__).with_name('persistent-compare.py'))
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)


def main():
    reader = persistent.Postgres('pg_lamina_test')
    writer = persistent.Postgres('pg_lamina_test')
    owned = False
    names = "('count_snapshot_target','count_snapshot_new')"

    def profile(expected, hits=None):
        p = json.loads(reader.query("SELECT lamina.profile_query("
            "'SELECT count(*) AS n FROM count_snapshot_target WHERE payload LIKE ''%needle%''')"))
        assert p['rows'] == [{'n': expected}], p
        if hits is not None:
            assert (p['condition_cache']['hits'] > 0) == hits, p
        return p

    try:
        assert writer.query('SELECT count(*) FROM lamina.tables WHERE name IN '+names) == '0'
        writer.query("BEGIN; CREATE TABLE count_snapshot_source AS SELECT i::bigint AS id, "
                     "'needle-'||i::text AS payload FROM generate_series(1,1000) i; "
                     "CREATE TABLE count_snapshot_replacement AS SELECT i::bigint AS id, "
                     "'needle-'||i::text AS payload FROM generate_series(1,7) i; "
                     "SELECT lamina.convert_table('count_snapshot_source','count_snapshot_target'); "
                     "SELECT lamina.convert_table('count_snapshot_replacement','count_snapshot_new'); COMMIT")
        owned = True
        reader.query("LOAD 'pg_lamina'")
        assert reader.query('SHOW lamina.condition_count_cache') == 'off'
        reader.query('SET lamina.condition_cache=on; SET lamina.condition_count_cache=on')
        cold = profile(1000, False)
        warm = profile(1000, True)
        assert warm['read_bytes'] < cold['read_bytes'], (cold, warm)

        # A positive entry cannot supply actual column values or bypass opt-out.
        p = json.loads(reader.query("SELECT lamina.profile_query("
            "'SELECT sum(id) AS n FROM count_snapshot_target WHERE payload LIKE ''%needle%''')"))
        assert p['rows'] == [{'n': 500500}] and p['condition_cache']['hits'] == 0, p
        reader.query('SET lamina.condition_count_cache=off')
        profile(1000, False)
        reader.query('SET lamina.condition_count_cache=on; BEGIN ISOLATION LEVEL REPEATABLE READ')
        profile(1000, True)
        writer.query("UPDATE lamina.segments dst SET data=src.data FROM lamina.segments src "
                     "WHERE dst.table_id=(SELECT id FROM lamina.tables WHERE name='count_snapshot_target') "
                     "AND src.table_id=(SELECT id FROM lamina.tables WHERE name='count_snapshot_new') "
                     "AND dst.ordinal=src.ordinal")
        profile(1000, True)
        reader.query('COMMIT')
        profile(7, False)
        profile(7, True)

        # Equal-length replacement must invalidate even when the bytes match.
        reader.query("BEGIN; UPDATE lamina.segments SET data=data WHERE table_id="
                     "(SELECT id FROM lamina.tables WHERE name='count_snapshot_target')")
        profile(7, False)
        profile(7, True)
        reader.query('ROLLBACK')
        profile(7, False)
        profile(7, True)

        # Reusing the logical name must not reuse the former table's counts.
        writer.query("BEGIN; DELETE FROM lamina.tables WHERE name='count_snapshot_target'; "
                     "CREATE TABLE count_snapshot_recreated AS SELECT 1::bigint AS id, 'needle'::text AS payload; "
                     "SELECT lamina.convert_table('count_snapshot_recreated','count_snapshot_target'); COMMIT")
        profile(1, False)
        profile(1, True)
        print('Positive count cache: reuse, opt-out, value projection, snapshots, replacement, rollback, recreation passed')
    finally:
        try:
            reader.query('ROLLBACK')
            writer.query('ROLLBACK')
            if owned:
                writer.query('DELETE FROM lamina.tables WHERE name IN '+names)
                writer.query('DROP TABLE IF EXISTS count_snapshot_source,count_snapshot_replacement,count_snapshot_recreated')
        finally:
            reader.close()
            writer.close()


if __name__ == '__main__':
    main()
