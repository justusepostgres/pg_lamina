\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
DO $$ BEGIN ASSERT current_setting('analytics.encoded_counts')='off'; END $$;
CREATE TABLE encoded_original AS
 SELECT CASE WHEN i%7=0 THEN NULL ELSE (i%5)::smallint END k, i::integer other
 FROM generate_series(1,4099) i;
CREATE TABLE encoded_replacement AS SELECT 9::smallint k, 1::integer other;
SELECT analytics.convert_table('encoded_original','encoded_a');
SELECT analytics.convert_table('encoded_replacement','encoded_b');

CREATE FUNCTION pg_temp.check_encoded(sql text, admitted bool) RETURNS void LANGUAGE plpgsql AS $$
DECLARE ordinary jsonb; native jsonb;
BEGIN
 PERFORM set_config('analytics.encoded_counts','off',true);
 ordinary := analytics.profile_query(sql);
 PERFORM set_config('analytics.encoded_counts','on',true);
 -- Repeat to exercise cached logical plans without retaining data-derived plans.
 FOR i IN 1..2 LOOP
   native := analytics.profile_query(sql);
   ASSERT native->'rows'=ordinary->'rows', sql || ': result mismatch';
   ASSERT (native->'encoded_counts'->>'used')::bool=admitted,
     sql || ': ' || (native->'encoded_counts')::text;
   IF admitted THEN
     ASSERT NOT (native->'physical_plan_cache'->>'hit')::bool;
   END IF;
 END LOOP;
END $$;
SET LOCAL analytics.physical_plan_cache=on;
SELECT pg_temp.check_encoded('SELECT k,count(*) AS n FROM encoded_a GROUP BY k ORDER BY k NULLS FIRST',true);
SELECT pg_temp.check_encoded('SELECT h.k,count(*) AS n FROM encoded_a h WHERE k<>0 OR k IS NULL GROUP BY h.k HAVING count(*)>1 ORDER BY n DESC,k NULLS FIRST LIMIT 3',true);
SELECT pg_temp.check_encoded('SELECT k,count(k) AS n FROM encoded_a GROUP BY k ORDER BY k NULLS FIRST',false);
SELECT pg_temp.check_encoded('SELECT k,count(*) AS n FROM encoded_a WHERE other>100 GROUP BY k ORDER BY k NULLS FIRST',false);
SAVEPOINT original_data;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_b') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_a') AND ordinal=0;
SELECT pg_temp.check_encoded('SELECT k,count(*) AS n FROM encoded_a GROUP BY k ORDER BY k NULLS FIRST',true);
DO $$ BEGIN
 ASSERT (analytics.profile_query('SELECT k,count(*) AS n FROM encoded_a GROUP BY k')->'rows')='[{"k":9,"n":1}]'::jsonb;
END $$;
ROLLBACK TO original_data;
SELECT pg_temp.check_encoded('SELECT k,count(*) AS n FROM encoded_a GROUP BY k ORDER BY k NULLS FIRST',true);
SET LOCAL analytics.memory_limit_mb=16;
SELECT pg_temp.check_encoded('SELECT k,count(*) AS n FROM encoded_a GROUP BY k ORDER BY k NULLS FIRST',false);
ROLLBACK;
