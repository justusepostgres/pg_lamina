\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE selection_original AS SELECT i::bigint id,
 CASE WHEN i%11=0 THEN NULL WHEN i%3=0 THEN 'βeta' ELSE 'plain' END::text tag,
 CASE WHEN i%7=0 THEN NULL ELSE i::bigint END payload
 FROM generate_series(1,131073) i;
CREATE TABLE selection_replacement AS SELECT 9::bigint id,'βeta'::text tag,42::bigint payload;
SELECT analytics.convert_table('selection_original','selection_a');
SELECT analytics.convert_table('selection_replacement','selection_b');
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=on;
SET LOCAL analytics.cache_limited_scans=on;
CREATE FUNCTION pg_temp.check_selection(sql text, admitted bool) RETURNS void LANGUAGE plpgsql AS $$
DECLARE ordinary jsonb; first_read jsonb; reused jsonb;
BEGIN
 PERFORM set_config('analytics.row_selection_cache','off',true);
 ordinary:=analytics.profile_query(sql);
 PERFORM set_config('analytics.row_selection_cache','on',true);
 first_read:=analytics.profile_query(sql);
 reused:=analytics.profile_query(sql);
 ASSERT ordinary->'rows'=first_read->'rows' AND ordinary->'rows'=reused->'rows',sql||': result mismatch';
 ASSERT ((reused->'condition_cache'->'row_selections'->>'reuse_files')::int>0)=admitted,sql||': '||reused::text;
 ASSERT (reused->'condition_cache'->'row_selections'->>'accounted_bytes')::bigint <= 33554432;
END $$;
SELECT pg_temp.check_selection('SELECT tag,COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE tag LIKE ''%β%'' GROUP BY tag ORDER BY tag NULLS FIRST',true);
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE tag IS NULL',true);
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE id%2=0',true);
DO $$
DECLARE q text := 'SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE id%2=0';
        ordinary jsonb; reused jsonb;
BEGIN
 PERFORM set_config('analytics.row_selection_cache_mb','0',true);
 ordinary := analytics.profile_query(q);
 ASSERT ordinary#>>'{condition_cache,row_selections,limit_bytes}'='0';
 ASSERT ordinary#>>'{condition_cache,row_selections,accounted_bytes}'='0';
 PERFORM set_config('analytics.row_selection_cache_mb','1',true);
 PERFORM analytics.profile_query(q);
 reused := analytics.profile_query(q);
 ASSERT reused->'rows'=ordinary->'rows';
 ASSERT reused#>>'{condition_cache,row_selections,limit_bytes}'='1048576';
 ASSERT (reused#>>'{condition_cache,row_selections,reuse_files}')::int>0;
END $$;
SET LOCAL analytics.row_selection_cache_mb=32;
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE id>=257 AND id<514',true);
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE length(tag)>1',false);
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a',false);
SELECT pg_temp.check_selection('SELECT tag,COUNT(*) AS n FROM selection_a WHERE tag IS NOT NULL GROUP BY tag ORDER BY tag LIMIT 1',true);
SAVEPOINT original_data;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='selection_a') AND ordinal<>0;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='selection_b') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='selection_a') AND ordinal=0;
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE tag LIKE ''%β%''',true);
DO $$ BEGIN ASSERT analytics.profile_query('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE tag LIKE ''%β%''')->'rows'='[{"n":1,"s":42}]'::jsonb; END $$;
ROLLBACK TO original_data;
SELECT pg_temp.check_selection('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_a WHERE tag LIKE ''%β%''',true);
ROLLBACK;
