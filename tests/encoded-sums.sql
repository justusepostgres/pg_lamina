\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE encoded_sum_original AS
 SELECT CASE WHEN i%7=0 THEN NULL ELSE (i%23-7)::smallint END k,
        CASE WHEN i%5=0 THEN NULL ELSE i::integer END other
 FROM generate_series(1,131073) i;
CREATE TABLE encoded_sum_replacement AS SELECT 9::smallint k, NULL::integer other;
CREATE TABLE encoded_sum_nulls AS SELECT NULL::smallint k FROM generate_series(1,4);
SELECT analytics.convert_table('encoded_sum_original','encoded_sum_a');
SELECT analytics.convert_table('encoded_sum_replacement','encoded_sum_b');
SELECT analytics.convert_table('encoded_sum_nulls','encoded_sum_nulls');
CREATE FUNCTION pg_temp.check_encoded_sum(sql text, admitted bool) RETURNS void LANGUAGE plpgsql AS $$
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
   ASSERT native->'encoded_counts'->>'kind'='scalar_sum_count';
   ASSERT NOT (native->'physical_plan_cache'->>'hit')::bool;
  END IF;
 END LOOP;
END $$;
SET LOCAL analytics.physical_plan_cache=on;
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total,COUNT(k) AS nonnull,COUNT(*) AS n FROM encoded_sum_a',true);
SELECT pg_temp.check_encoded_sum('SELECT SUM(CAST(k AS BIGINT)) AS total,COUNT(CAST(k AS BIGINT)) AS n FROM encoded_sum_a',true);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k),SUM(k+1),SUM(k+89) FROM encoded_sum_a',true);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total,COUNT(k) AS nonnull,COUNT(*) AS n FROM encoded_sum_nulls',true);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total FROM encoded_sum_a HAVING SUM(k)>0',true);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k),COUNT(other) FROM encoded_sum_a',false);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k),SUM(other) FROM encoded_sum_a',false);
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) FROM encoded_sum_a WHERE k>0',false);
SELECT pg_temp.check_encoded_sum('SELECT SUM(DISTINCT k) FROM encoded_sum_a',false);
SELECT pg_temp.check_encoded_sum('SELECT COUNT(*) FROM encoded_sum_a',false);
SAVEPOINT original_data;
-- Restrict to one source segment so replacement changes both values and row count.
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_sum_a') AND ordinal<>0;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_sum_b') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='encoded_sum_a') AND ordinal=0;
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total,COUNT(*) AS n FROM encoded_sum_a',true);
DO $$ BEGIN ASSERT (analytics.profile_query('SELECT SUM(k) AS total,COUNT(*) AS n FROM encoded_sum_a')->'rows')='[{"total":9,"n":1}]'::jsonb; END $$;
ROLLBACK TO original_data;
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total,COUNT(*) AS n FROM encoded_sum_a',true);
SET LOCAL analytics.memory_limit_mb=16;
SELECT pg_temp.check_encoded_sum('SELECT SUM(k) AS total,COUNT(*) AS n FROM encoded_sum_a',false);
ROLLBACK;
