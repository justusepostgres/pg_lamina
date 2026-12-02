\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
CREATE TABLE worker_source AS
SELECT (i % 3001)::integer AS k, i AS v FROM generate_series(1,150000) i;
SELECT analytics.convert_table('worker_source','worker_fixture');
SET LOCAL analytics.profile_execution=on;
SET LOCAL analytics.physical_plan_cache=on;
DO $test$
DECLARE
 workers integer;
 expected jsonb;
 profile jsonb;
 q text := 'SELECT k,sum(v) AS n FROM worker_fixture GROUP BY k ORDER BY n DESC,k LIMIT 10';
BEGIN
 FOREACH workers IN ARRAY ARRAY[4,1,2,4] LOOP
   PERFORM set_config('analytics.query_workers', workers::text, true);
   profile := analytics.profile_query(q);
   IF expected IS NULL THEN expected := profile->'rows'; END IF;
   ASSERT jsonb_array_length(expected)=10 AND profile->'rows'=expected;
   IF workers>1 THEN
     ASSERT strpos(profile->>'execution_plan', 'input_partitions=' || workers::text) > 0;
   ELSE
     ASSERT (profile->>'execution_plan') !~ 'input_partitions=([2-9]|[1-9][0-9]+)';
   END IF;
 END LOOP;
END $test$;
ROLLBACK;
