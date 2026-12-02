\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
SET LOCAL analytics.dictionary_limit_kb=64;
CREATE TABLE dict_mixed_source AS SELECT i::bigint id,
 CASE WHEN i%17=0 THEN NULL
 WHEN i<=131072 THEN CASE WHEN i%3=0 THEN 'google 東京' ELSE 'plain' END
 ELSE md5(i::text)||CASE WHEN i%3=0 THEN 'google 東京' ELSE 'plain' END END::text url,
 ('group-'||(i%13))::text category
 FROM generate_series(1,262144) i;
CREATE TEMP TABLE dict_mixed_oracle AS TABLE dict_mixed_source;
SELECT analytics.convert_table('dict_mixed_source','dict_mixed');
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=on;
DO $$ DECLARE sql text; expected jsonb; p jsonb; BEGIN
 ASSERT (SELECT count(*) FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='dict_mixed'))=2;
 FOREACH sql IN ARRAY ARRAY[
  'SELECT COUNT(*) AS n FROM dict_mixed WHERE url LIKE ''%google%''',
  'SELECT category,COUNT(*) AS n FROM dict_mixed WHERE url LIKE ''%google%'' GROUP BY category ORDER BY category'
 ] LOOP
  IF sql LIKE 'SELECT COUNT%' THEN
   SELECT jsonb_build_array(jsonb_build_object('n',count(*))) INTO expected FROM dict_mixed_oracle WHERE url LIKE '%google%';
  ELSE
   SELECT jsonb_agg(to_jsonb(t) ORDER BY category) INTO expected FROM
    (SELECT category,count(*) n FROM dict_mixed_oracle WHERE url LIKE '%google%' GROUP BY category) t;
  END IF;
  PERFORM set_config('analytics.dictionary_filter','off',true);
  ASSERT analytics.profile_query(sql)->'rows'=expected;
  PERFORM set_config('analytics.dictionary_filter','on',true);
  FOR repeat IN 1..3 LOOP
   p:=analytics.profile_query(sql);
   ASSERT p->'rows'=expected,p::text;
   ASSERT (p->'cache_usage'->'dictionary_filter'->>'files')::int=1,p::text;
   ASSERT (p->'cache_usage'->'dictionary_filter'->'predicate'->>'dictionary_calls')::int>0,p::text;
   IF repeat>1 THEN ASSERT (p->'physical_plan_cache'->>'hit')::boolean,p::text; END IF;
  END LOOP;
 END LOOP;
END $$;
ROLLBACK;
