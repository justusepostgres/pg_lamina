\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE integer_prepass_source AS SELECT
 CASE WHEN i%19=0 THEN NULL WHEN i%10=0 THEN (i%17)::bigint ELSE i::bigint END k,
 (i%13)::bigint v FROM generate_series(1,131073) i;
CREATE TEMP TABLE integer_prepass_expected AS SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST) AS rows FROM
 (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_source GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7) r;
CREATE TEMP TABLE integer_prepass_positional_expected AS SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS LAST,v NULLS LAST) AS rows FROM
 (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_source GROUP BY k,v ORDER BY c DESC,1,2,3,4,5 LIMIT 7) r;
SELECT analytics.convert_table('integer_prepass_source','integer_prepass_fixture');
SET LOCAL analytics.integer_prepass=on;
SET LOCAL analytics.physical_plan_cache=on;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_fixture GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7');
 ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_prepass_expected),p::text;
 ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'false',p::text;
 ASSERT (p->'integer_prepass'->>'reason') IS NOT DISTINCT FROM 'input too small or cardinality unknown',p::text;
END $$;
SET LOCAL analytics.integer_prepass_min_rows=0;
DO $$ DECLARE p jsonb; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query('SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_fixture GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_prepass_expected),p::text;
  ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'true',p::text;
  ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'false',p::text;
 END LOOP;
END $$;
DO $$ DECLARE p jsonb; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query('SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_fixture GROUP BY k,v ORDER BY c DESC,1,2,3,4,5 LIMIT 7');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_prepass_positional_expected),p::text;
  ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'true',p::text;
  ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'false',p::text;
 END LOOP;
END $$;
-- The paired benchmark wraps results in aliases to compare JSON columns.
DO $$ DECLARE p jsonb; expected jsonb; BEGIN
 SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
  'c0',r->'k','c1',r->'v','c2',r->'c','c3',r->'s','c4',r->'a')) ORDER BY ord)
 INTO expected FROM integer_prepass_positional_expected,
 LATERAL jsonb_array_elements(rows) WITH ORDINALITY AS e(r,ord);
 p:=analytics.profile_query('SELECT * FROM (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_prepass_fixture GROUP BY k,v ORDER BY c DESC,1,2,3,4,5 LIMIT 7) AS result(c0,c1,c2,c3,c4)');
 ASSERT (p->'rows') IS NOT DISTINCT FROM expected,p::text;
 ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'true',p::text;
 ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'false',p::text;
END $$;
ROLLBACK;
