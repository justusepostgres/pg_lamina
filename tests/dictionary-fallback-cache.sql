\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE dict_fallback_source AS SELECT i::bigint id,
 CASE WHEN i%3=0 THEN 'needle' ELSE 'plain' END::text url FROM generate_series(1,131073) i;
CREATE TEMP TABLE dict_fallback_expected AS SELECT jsonb_agg(to_jsonb(r) ORDER BY url) rows FROM
 (SELECT url,count(*) n,sum(id) s FROM dict_fallback_source WHERE url LIKE '%needle%' GROUP BY url) r;
SELECT analytics.convert_table('dict_fallback_source','dict_fallback_fixture');
SET LOCAL analytics.dictionary_filter=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.physical_plan_cache=on;
DO $$ DECLARE p jsonb; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query('SELECT url,count(*) n,sum(id) s FROM dict_fallback_fixture WHERE url LIKE ''%needle%'' GROUP BY url ORDER BY url');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM dict_fallback_expected),p::text;
  ASSERT (p->'cache_usage'->'dictionary_filter'->>'files') IS NOT DISTINCT FROM '0',p::text;
  IF attempt>1 THEN
   ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'true',p::text;
   ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files') IS NOT DISTINCT FROM '2',p::text;
  END IF;
 END LOOP;
END $$;
ROLLBACK;
