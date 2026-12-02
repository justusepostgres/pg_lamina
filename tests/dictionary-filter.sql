\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE dict_source AS SELECT i::bigint id,
 CASE WHEN i%7=0 THEN NULL WHEN i%3=0 THEN 'google 東京' ELSE 'plain' END::text url,
 ('group-'||(i%13))::text category FROM generate_series(1,131073) i;
CREATE TEMP TABLE dict_oracle AS TABLE dict_source;
CREATE TABLE dict_replacement AS SELECT 1::bigint id,'google 東京'::text url,'replacement'::text category;
SELECT analytics.convert_table('dict_source','dict_data');
SELECT analytics.convert_table('dict_replacement','dict_new');
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=on;
CREATE FUNCTION pg_temp.check_dictionary(sql text, expected jsonb, encoded boolean, array_expected boolean DEFAULT true) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p jsonb; q jsonb;
BEGIN
 PERFORM set_config('analytics.dictionary_filter','off',true);
 ASSERT analytics.profile_query(sql)->'rows'=expected;
 PERFORM set_config('analytics.dictionary_filter','on',true);
 p:=analytics.profile_query(sql);
 q:=analytics.profile_query(sql);
 ASSERT p->'rows'=expected,p::text;
 ASSERT q->'rows'=expected,q::text;
 ASSERT (q->'physical_plan_cache'->>'hit')::boolean,q::text;
 IF encoded THEN
  ASSERT (q->'cache_usage'->'dictionary_filter'->>'files')::int>0,q::text;
  ASSERT (q->'cache_usage'->'dictionary_filter'->'predicate'->>'calls')::int>0,q::text;
  IF array_expected THEN
   ASSERT (q->'cache_usage'->'dictionary_filter'->'predicate'->>'dictionary_calls')::int>0,q::text;
  END IF;
 ELSE
  ASSERT (q->'cache_usage'->'dictionary_filter'->>'files')::int=0,q::text;
 END IF;
END $$;
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE contains(url,''google'')',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%google%'),true);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE NOT contains(url,''東京'')',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url NOT LIKE '%東京%'),true);
SELECT pg_temp.check_dictionary('SELECT category,COUNT(*) AS n FROM dict_data WHERE contains(url,''google'') GROUP BY category ORDER BY category',
 (SELECT jsonb_agg(to_jsonb(t) ORDER BY category) FROM (SELECT category,count(*) n FROM dict_oracle WHERE url LIKE '%google%' GROUP BY category) t),true);
-- ClickBench-style LIKE is normalized only for literal substring patterns.
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url LIKE ''%google%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%google%'),true);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url NOT LIKE ''%東京%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url NOT LIKE '%東京%'),true);
SELECT pg_temp.check_dictionary('SELECT category,COUNT(*) AS n FROM dict_data WHERE url LIKE ''%google%'' GROUP BY category ORDER BY category',
 (SELECT jsonb_agg(to_jsonb(t) ORDER BY category) FROM (SELECT category,count(*) n FROM dict_oracle WHERE url LIKE '%google%' GROUP BY category) t),true);
-- Internal wildcards, ILIKE, explicit ESCAPE and empty patterns stay ordinary.
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url LIKE ''%goo_le%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%goo_le%'),false);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url LIKE ''%goo%le%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%goo%le%'),false);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url ILIKE ''%GOOGLE%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url ILIKE '%GOOGLE%'),false);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url LIKE ''%google%'' ESCAPE ''\''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%google%' ESCAPE '\'),false);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE url LIKE ''%%''',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%%'),false);
-- Output keys and empty needles must keep the ordinary representation.
SELECT pg_temp.check_dictionary('SELECT url,COUNT(*) AS n FROM dict_data WHERE contains(url,''google'') GROUP BY url ORDER BY url',
 (SELECT jsonb_agg(to_jsonb(t) ORDER BY url) FROM (SELECT url,count(*) n FROM dict_oracle WHERE url LIKE '%google%' GROUP BY url) t),false);
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE contains(url,'''')',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(url))) FROM dict_oracle),false);
SAVEPOINT before_replace;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='dict_data') AND ordinal<>0;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='dict_new') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='dict_data') AND ordinal=0;
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE contains(url,''google'')','[{"n":1}]',true,false);
ROLLBACK TO before_replace;
SELECT pg_temp.check_dictionary('SELECT COUNT(*) AS n FROM dict_data WHERE contains(url,''google'')',
 (SELECT jsonb_build_array(jsonb_build_object('n',count(*))) FROM dict_oracle WHERE url LIKE '%google%'),true);
ROLLBACK;
