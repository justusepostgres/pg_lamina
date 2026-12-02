\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE encoded_multi_original AS
 SELECT CASE WHEN i%7=0 THEN NULL ELSE (i%23-7)::smallint END a,
        CASE WHEN i%5=0 THEN NULL ELSE (i%601-100)::integer END b
 FROM generate_series(1,131073) i;
CREATE TABLE encoded_multi_replacement AS SELECT 9::smallint a, 20::integer b;
CREATE TABLE encoded_multi_nulls AS SELECT NULL::smallint a,NULL::integer b FROM generate_series(1,4);
CREATE TABLE encoded_multi_empty(a smallint,b integer);
SELECT analytics.convert_table('encoded_multi_original','encoded_multi_a');
SELECT analytics.convert_table('encoded_multi_replacement','encoded_multi_b');
SELECT analytics.convert_table('encoded_multi_nulls','encoded_multi_nulls');
SELECT analytics.convert_table('encoded_multi_empty','encoded_multi_empty');
CREATE FUNCTION pg_temp.check_encoded_multi(sql text, admitted bool) RETURNS void LANGUAGE plpgsql AS $$
DECLARE ordinary jsonb; native jsonb;
BEGIN
 PERFORM set_config('analytics.encoded_counts','off',true);
 ordinary:=analytics.profile_query(sql);
 PERFORM set_config('analytics.encoded_counts','on',true);
 FOR i IN 1..2 LOOP
  native:=analytics.profile_query(sql);
  ASSERT native->'rows'=ordinary->'rows',sql||': result mismatch';
  ASSERT (native->'encoded_counts'->>'used')::bool=admitted,sql||': '||(native->'encoded_counts')::text;
  IF admitted THEN
   ASSERT native->'encoded_counts'->>'kind'='multi_sum_count_avg';
   ASSERT NOT (native->'physical_plan_cache'->>'hit')::bool;
  END IF;
 END LOOP;
END $$;
SET LOCAL analytics.physical_plan_cache=on;
SELECT pg_temp.check_encoded_multi('SELECT SUM(a) AS s,COUNT(*) AS n,AVG(b) AS avg_b FROM encoded_multi_a',true);
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),SUM(b),COUNT(a),COUNT(b),AVG(a),AVG(b) FROM encoded_multi_a',true);
SELECT pg_temp.check_encoded_multi('SELECT AVG(a),AVG(b) FROM encoded_multi_a HAVING SUM(a)>0',true);
SELECT pg_temp.check_encoded_multi('SELECT AVG(CAST(a AS DOUBLE)),AVG(b) FROM encoded_multi_a',true);
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(b),COUNT(*) FROM encoded_multi_nulls',true);
-- Empty storage may have no segments; only result equality is required here.
DO $$ DECLARE ordinary jsonb; native jsonb; BEGIN
 PERFORM set_config('analytics.encoded_counts','off',true);
 ordinary:=analytics.profile_query('SELECT SUM(a),AVG(b),COUNT(*) FROM encoded_multi_empty')->'rows';
 PERFORM set_config('analytics.encoded_counts','on',true);
 native:=analytics.profile_query('SELECT SUM(a),AVG(b),COUNT(*) FROM encoded_multi_empty')->'rows';
 ASSERT ordinary=native;
END $$;
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(b) FROM encoded_multi_a WHERE b>0',false);
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(DISTINCT b) FROM encoded_multi_a',false);
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(b+1) FROM encoded_multi_a',false);
SAVEPOINT original_data;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_multi_a') AND ordinal<>0;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_multi_b') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_multi_a') AND ordinal=0;
SELECT pg_temp.check_encoded_multi('SELECT SUM(a) AS s,AVG(b) AS avg_b,COUNT(*) AS n FROM encoded_multi_a',true);
DO $$ BEGIN ASSERT (analytics.profile_query('SELECT SUM(a) AS s,AVG(b) AS avg_b,COUNT(*) AS n FROM encoded_multi_a')->'rows')='[{"s":9,"avg_b":20.0,"n":1}]'::jsonb; END $$;
ROLLBACK TO original_data;
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(b),COUNT(*) FROM encoded_multi_a',true);
SET LOCAL analytics.memory_limit_mb=16;
SELECT pg_temp.check_encoded_multi('SELECT SUM(a),AVG(b),COUNT(*) FROM encoded_multi_a',false);
ROLLBACK;
