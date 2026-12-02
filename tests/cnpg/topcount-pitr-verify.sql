\set ON_ERROR_STOP on
DO $$ BEGIN
 ASSERT NOT pg_is_in_recovery();
 ASSERT to_regclass('topcount_pitr_keep_source') IS NULL;
 ASSERT to_regclass('topcount_pitr_later_source') IS NULL;
 ASSERT to_regclass('topcount_pitr_rollback_source') IS NOT NULL;
 ASSERT (SELECT label FROM topcount_pitr_rollback_source WHERE id=9)='rollback remains heap';
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name IN ('topcount_pitr_rolled_back','topcount_pitr_later'));
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM topcount_pitr_keep') q)='3';
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM topcount_pitr_keep WHERE id=1') q)='復元-世界';
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM topcount_pitr_keep WHERE label IS NULL') q)='1';
END $$;
SELECT json_agg(json_build_object('name',t.name,'ordinal',s.ordinal,'sha256',encode(sha256(s.data),'hex')) ORDER BY t.name,s.ordinal)
FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id;
