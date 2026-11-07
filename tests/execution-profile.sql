\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE profile_source AS SELECT i::integer AS value FROM generate_series(0,999) i;
SELECT analytics.convert_table('profile_source','profile_fixture');
DO $$
DECLARE p jsonb; statement text := 'SELECT sum(value) AS total FROM profile_fixture WHERE value>100';
BEGIN
 PERFORM set_config('analytics.profile_execution','off',true);
 p:=analytics.profile_query(statement);
 ASSERT p->'rows'='[{"total":494450}]'::jsonb;
 ASSERT p->'execution_plan'='null'::jsonb;
 ASSERT (p->'cache_usage'->>'metadata_entries')::bigint>0;
 ASSERT (p->'cache_usage'->>'metadata_bytes')::bigint>0;
 ASSERT (p->'cache_usage'->>'metadata_bytes')::bigint <= (p->'cache_usage'->>'metadata_limit_bytes')::bigint;
 PERFORM set_config('analytics.profile_execution','on',true);
 p:=analytics.profile_query(statement);
 ASSERT p->'rows'='[{"total":494450}]'::jsonb;
 ASSERT length(p->>'execution_plan')>0;
 ASSERT p->>'execution_plan' LIKE '%metrics=%';
 ASSERT (p->>'plan_cache_hit')::boolean, 'profiling toggle unnecessarily invalidated logical plan';
 PERFORM set_config('analytics.profile_execution','off',true);
 p:=analytics.profile_query(statement);
 ASSERT p->'execution_plan'='null'::jsonb;
 ASSERT p->'rows'='[{"total":494450}]'::jsonb;
END $$;
ROLLBACK;
