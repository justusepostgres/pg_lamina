\set ON_ERROR_STOP on
DO $$ BEGIN
 ASSERT (SELECT extversion FROM pg_extension WHERE extname='pg_analytics')='0.2.0';
 ASSERT to_regclass('upgrade_source') IS NULL;
 ASSERT to_regclass('upgrade_new_source') IS NULL;
 ASSERT (SELECT count(*) FROM upgrade_expected)=2;
 ASSERT NOT EXISTS (
   (SELECT ordinal,encode(sha256(data),'hex') FROM analytics.segments
    WHERE table_id=(SELECT id FROM analytics.tables WHERE name='upgrade_existing')
    EXCEPT SELECT ordinal,sha256 FROM upgrade_expected)
   UNION ALL
   (SELECT ordinal,sha256 FROM upgrade_expected
    EXCEPT SELECT ordinal,encode(sha256(data),'hex') FROM analytics.segments
    WHERE table_id=(SELECT id FROM analytics.tables WHERE name='upgrade_existing'))
 );
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM upgrade_existing') q)='131073';
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM upgrade_existing WHERE label IS NULL') q)='18724';
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM upgrade_existing WHERE id=131073') q)='移行-131073';
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM upgrade_new WHERE id=3') q)='新しい';
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM upgrade_new') q)='3';
 ASSERT NOT EXISTS (
   SELECT FROM pg_proc p, LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
   WHERE p.oid='analytics.convert_table_sorted(regclass,text,text[])'::regprocedure
     AND a.grantee=0 AND a.privilege_type='EXECUTE'
 );
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),'version',(SELECT extversion FROM pg_extension WHERE extname='pg_analytics'),
  'segments',(SELECT json_agg(json_build_object('name',t.name,'ordinal',s.ordinal,'sha256',encode(sha256(s.data),'hex')) ORDER BY t.name,s.ordinal)
    FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id));
