\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
DO $$ BEGIN
 ASSERT current_setting('analytics.exact_top_count')='off';
END $$;
SET LOCAL analytics.memory_limit_mb=64;
CREATE TABLE exact_count_source AS
 SELECT i::bigint AS id,
 CASE WHEN i<=30000 THEN 'alpha' WHEN i<=50000 THEN 'βeta'
      WHEN i<=65000 THEN NULL ELSE 'rare-'||i::text END AS tag
 FROM generate_series(1,70000) i;
CREATE TEMP TABLE exact_count_expected AS
 SELECT jsonb_strip_nulls(jsonb_agg(jsonb_build_object('label',tag,'total',n,'marker',7)
         ORDER BY n DESC,tag ASC NULLS FIRST)) AS rows
 FROM (SELECT tag,count(*) AS n FROM exact_count_source GROUP BY tag
       ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3) q;
SELECT analytics.convert_table('exact_count_source','exact_count_fixture');
SET LOCAL analytics.exact_top_count=on;
DO $$ DECLARE p jsonb; repeated jsonb; BEGIN
 p:=analytics.profile_query('SELECT COUNT(*) AS total,tag AS label,7 AS marker FROM exact_count_fixture GROUP BY tag ORDER BY total DESC,label ASC NULLS FIRST LIMIT 3');
 ASSERT (p->'exact_top_count'->>'used')::boolean, p::text;
 ASSERT (p->'exact_top_count'->>'passes')::int=2;
 ASSERT (p->'exact_top_count'->>'input_rows')::bigint=70000;
 ASSERT (p->'exact_top_count'->>'kth_exact_count')::bigint > (p->'exact_top_count'->>'exclusion_bound')::bigint;
 ASSERT p->'rows'=(SELECT rows FROM exact_count_expected);
 repeated:=analytics.profile_query('SELECT COUNT(*) AS total,tag AS label,7 AS marker FROM exact_count_fixture GROUP BY tag ORDER BY total DESC,label ASC NULLS FIRST LIMIT 3');
 ASSERT repeated->'rows'=p->'rows';
 ASSERT (repeated->>'plan_cache_hit')::boolean;
END $$;
-- Unsupported plans must execute normally and retain their actual semantics.
DO $$ DECLARE sql text; ordinary jsonb; candidate jsonb; BEGIN
 FOREACH sql IN ARRAY ARRAY[
  'SELECT tag,count(tag) AS n FROM exact_count_fixture GROUP BY tag ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3',
  'SELECT tag,count(*) AS n FROM exact_count_fixture WHERE id>10000 GROUP BY tag ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3',
  'SELECT tag,count(*) AS n FROM exact_count_fixture GROUP BY tag ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3 OFFSET 1',
  'SELECT tag,count(*) AS n FROM exact_count_fixture GROUP BY tag ORDER BY n ASC,tag ASC NULLS FIRST LIMIT 3'
 ] LOOP
  PERFORM set_config('analytics.exact_top_count','off',true);
  ordinary:=analytics.profile_query(sql);
  PERFORM set_config('analytics.exact_top_count','on',true);
  candidate:=analytics.profile_query(sql);
  ASSERT NOT (candidate->'exact_top_count'->>'used')::boolean, sql;
  ASSERT ordinary->'rows'=candidate->'rows', sql;
 END LOOP;
END $$;
ROLLBACK;
