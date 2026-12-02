\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE decoded_selection_source AS SELECT i::bigint k,
 CASE WHEN i%4096=0 THEN 'keep' ELSE 'discard' END marker,
 CASE WHEN i%7=0 THEN NULL ELSE repeat('long payload ',20)||i::text END payload
 FROM generate_series(1,131073) i;
CREATE TEMP TABLE decoded_selection_expected AS
 SELECT jsonb_build_array(jsonb_build_object('n',count(*),'s',sum(k),'m',min(payload))) rows
 FROM decoded_selection_source WHERE marker LIKE '%keep%';
SELECT analytics.convert_table('decoded_selection_source','decoded_selection_fixture');
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.decoded_selection_cache=on;
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.profile_execution=on;
SET LOCAL analytics.encoded_counts=off;
SET LOCAL analytics.exact_top_count=off;
DO $$ DECLARE p jsonb; plan text; BEGIN
 FOR attempt IN 1..4 LOOP
  p:=analytics.profile_query('SELECT count(*) n,sum(k) s,min(payload) m FROM decoded_selection_fixture WHERE marker LIKE ''%keep%''');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM decoded_selection_expected),p::text;
  plan:=p->>'execution_plan';
  IF attempt=2 THEN
   ASSERT position('decoded_capture_files=1' in plan)>0,p::text;
  ELSIF attempt>=3 THEN
   ASSERT position('empty_selection_files=1' in plan)>0,p::text;
   ASSERT position('decoded_hit_files=1' in plan)>0,p::text;
   ASSERT position('file_streams_opened=0' in plan)>0,p::text;
  END IF;
 END LOOP;
END $$;
-- Disabling the cache releases resident data and preserves query results.
SET LOCAL analytics.decoded_selection_cache=off;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) n,sum(k) s,min(payload) m FROM decoded_selection_fixture WHERE marker LIKE ''%keep%''');
 ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM decoded_selection_expected),p::text;
 ASSERT (p->'cache_usage'->'decoded_selections'->>'owners')::int=0,p::text;
END $$;
ROLLBACK;
