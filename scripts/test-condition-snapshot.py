#!/usr/bin/env python3
"""Negative condition entries must obey concurrent PostgreSQL snapshots."""
import importlib.util
import json
from pathlib import Path
spec=importlib.util.spec_from_file_location('persistent',Path(__file__).with_name('persistent-compare.py'))
persistent=importlib.util.module_from_spec(spec);spec.loader.exec_module(persistent)
reader=persistent.Postgres('pg_analytics_test');writer=persistent.Postgres('pg_analytics_test')
names=['condition_snapshot_target','condition_snapshot_positive']
def profile():
    return json.loads(reader.query("SELECT analytics.profile_query('SELECT count(*) AS n FROM condition_snapshot_target WHERE payload LIKE ''%needle%''')"))
try:
    assert writer.query("SELECT count(*) FROM analytics.tables WHERE name IN ('condition_snapshot_target','condition_snapshot_positive')")=='0'
    writer.query("CREATE TABLE condition_snapshot_source AS SELECT md5(i::text) AS payload FROM generate_series(1,1000) i; CREATE TABLE condition_snapshot_new AS SELECT 'needle'::text AS payload")
    writer.query("SELECT analytics.convert_table('condition_snapshot_source','condition_snapshot_target'); SELECT analytics.convert_table('condition_snapshot_new','condition_snapshot_positive')")
    reader.query("LOAD 'pg_analytics'; SET analytics.condition_cache=on; BEGIN ISOLATION LEVEL REPEATABLE READ")
    assert profile()['rows']==[{'n':0}]
    p=profile();assert p['rows']==[{'n':0}] and p['condition_cache']['hits']>0
    writer.query("UPDATE analytics.segments dst SET data=src.data FROM analytics.segments src WHERE dst.table_id=(SELECT id FROM analytics.tables WHERE name='condition_snapshot_target') AND src.table_id=(SELECT id FROM analytics.tables WHERE name='condition_snapshot_positive')")
    p=profile();assert p['rows']==[{'n':0}] and p['condition_cache']['hits']>0,'repeatable-read snapshot lost'
    reader.query('COMMIT')
    p=profile();assert p['rows']==[{'n':1}] and p['condition_cache']['hits']==0,'stale negative entry after concurrent commit'
    print('Negative condition cache: repeatable-read and post-commit invalidation passed')
finally:
    reader.query('ROLLBACK')
    reader.close()
    writer.query("DELETE FROM analytics.tables WHERE name IN ('condition_snapshot_target','condition_snapshot_positive')")
    writer.close()
