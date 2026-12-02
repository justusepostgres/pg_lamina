\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE integer_cached_source AS SELECT
 CASE WHEN i%19=0 THEN NULL WHEN i%10=0 THEN (i%17)::bigint ELSE i::bigint END k,
 (i%13)::bigint v, CASE WHEN i%3=0 THEN NULL WHEN i%2=0 THEN '' ELSE 'hit' END AS phrase FROM generate_series(1,131073) i;
CREATE TEMP TABLE integer_cached_expected AS SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST) AS rows FROM
 (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_source GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7) r;
CREATE TEMP TABLE integer_cached_positional_expected AS SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS LAST,v NULLS LAST) AS rows FROM
 (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_source GROUP BY k,v ORDER BY c DESC,1,2,3,4,5 LIMIT 7) r;
CREATE TEMP TABLE integer_cached_filtered AS SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST) AS rows FROM
 (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_source WHERE phrase<>'' GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7) r;
CREATE TEMP TABLE integer_filtered_size AS SELECT count(*) AS survivors
 FROM integer_cached_source WHERE phrase<>'';
SELECT analytics.convert_table('integer_cached_source','integer_cached_fixture');
SET LOCAL analytics.integer_prepass=on;
SET LOCAL analytics.integer_prepass_cache=on;
SET LOCAL analytics.integer_prepass_min_rows=0;
SET LOCAL analytics.physical_plan_cache=on;
DO $$ DECLARE p jsonb; sql text:='SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_fixture GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7'; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query(sql);
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_expected),p::text;
  ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'true',p::text;
  ASSERT (p->'integer_prepass'->>'cache_hit')::boolean = (attempt>1),p::text;
  ASSERT (p->'integer_prepass'->>'cache_published')::boolean = (attempt=1),p::text;
  ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'false',p::text;
  ASSERT (p->'cache_usage'->'integer_keys'->>'accounted_bytes')::bigint BETWEEN 1 AND 1048576,p::text;
 END LOOP;
 -- Distinct immutable queries must retain independent key sets.
 p:=analytics.profile_query(sql || ' OFFSET 0');
 ASSERT p#>>'{integer_prepass,cache_published}'='true',p::text;
 ASSERT p->'rows' IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_expected),p::text;
 p:=analytics.profile_query(sql);
 ASSERT p#>>'{integer_prepass,cache_hit}'='true',p::text;
 ASSERT (p#>>'{cache_usage,integer_keys,entries}')::int=2,p::text;
 -- Fill the remaining slots. Touch the original query before overflowing
 -- the cache so that the OFFSET variant is least recently used.
 FOR variant IN 1..30 LOOP
  p:=analytics.profile_query(sql || ' /* distinct SQL ' || variant || ' */');
  ASSERT p#>>'{integer_prepass,cache_published}'='true',p::text;
 END LOOP;
 p:=analytics.profile_query(sql);
 ASSERT p#>>'{integer_prepass,cache_hit}'='true',p::text;
 p:=analytics.profile_query(sql || ' /* overflow */');
 ASSERT (p#>>'{cache_usage,integer_keys,entries}')::int=32,p::text;
 p:=analytics.profile_query(sql);
 ASSERT p#>>'{integer_prepass,cache_hit}'='true',p::text;
 p:=analytics.profile_query(sql || ' OFFSET 0');
 ASSERT p#>>'{integer_prepass,cache_hit}'='false',p::text;
 ASSERT (p#>>'{cache_usage,integer_keys,accounted_bytes}')::int <= 1048576,p::text;
 -- Folding a stable function must never make it eligible for key reuse.
 FOR attempt IN 1..2 LOOP
  p:=analytics.profile_query('SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_fixture WHERE now()=now() GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_expected),p::text;
  ASSERT (p->'integer_prepass'->>'cache_hit') IS NOT DISTINCT FROM 'false',p::text;
  ASSERT (p->'integer_prepass'->>'cache_published') IS NOT DISTINCT FROM 'false',p::text;
 END LOOP;
 PERFORM set_config('analytics.integer_prepass_cache','off',true);
 p:=analytics.profile_query(sql);
 ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_expected),p::text;
 ASSERT (p->'integer_prepass'->>'cache_hit') IS NOT DISTINCT FROM 'false',p::text;
 ASSERT (p->'cache_usage'->'integer_keys'->>'accounted_bytes')::bigint=0,p::text;
END $$;
-- The filter column is projected away before grouping. Ordinary column
-- projections preserve the input rows and can participate in key discovery.
SET LOCAL analytics.integer_prepass_cache=on;
DO $$ DECLARE p jsonb; BEGIN
 FOR attempt IN 1..2 LOOP
  p:=analytics.profile_query($q$SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_fixture WHERE phrase<>'' GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7$q$);
  ASSERT p->'rows' IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_filtered),p::text;
  ASSERT p#>>'{integer_prepass,used}'='true',p::text;
  ASSERT (p#>>'{integer_prepass,cache_hit}')::boolean IS NOT DISTINCT FROM (attempt=2),p::text;
 END LOOP;
END $$;
-- Capture a complete filtered scan above the threshold, then exercise equality
-- and one row above it. Replays must respect the active threshold as well.
SET LOCAL analytics.row_selection_cache=on;
DO $$
DECLARE
 p jsonb;
 survivors integer := (SELECT integer_filtered_size.survivors FROM integer_filtered_size);
 thresholds integer[] := ARRAY[survivors+1, survivors+1, survivors, survivors, survivors+1];
 query text := $q$SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cached_fixture
   WHERE phrase<>'' GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7$q$;
BEGIN
 FOR attempt IN 1..array_length(thresholds,1) LOOP
  PERFORM set_config('analytics.integer_prepass_min_rows',thresholds[attempt]::text,true);
  p := analytics.profile_query(query);
  ASSERT p->'rows' IS NOT DISTINCT FROM (SELECT rows FROM integer_cached_filtered),p::text;
  ASSERT (p#>>'{integer_prepass,used}')::boolean IS NOT DISTINCT FROM (attempt IN (3,4)),p::text;
  IF attempt=3 THEN
   ASSERT p#>>'{integer_prepass,reason}'='exact key admission from cached row selections',p::text;
  END IF;
  ASSERT (p#>>'{integer_prepass,cache_hit}')::boolean IS NOT DISTINCT FROM (attempt=4),p::text;
 END LOOP;
END $$;
ROLLBACK;

-- High-cardinality discovery must fit while its largest shard grows. The
-- grouped aggregate runs on the admitted keys after the first pass.
BEGIN;
SET LOCAL analytics.integer_prepass = on;
SET LOCAL analytics.integer_prepass_cache = on;
SET LOCAL analytics.integer_prepass_min_rows = 0;
SET LOCAL analytics.query_workers = 1;
SET LOCAL analytics.memory_limit_mb = 24;
CREATE TABLE prepass_pressure_source AS
SELECT CASE WHEN i % 50000 = 0 THEN -1 ELSE i END::bigint AS k,
       (i % 3)::bigint AS v
FROM generate_series(1, 1000000) i;
CREATE TEMP TABLE prepass_pressure_expected AS
SELECT jsonb_agg(to_jsonb(r) ORDER BY c DESC, k, v) AS rows
FROM (SELECT k, v, count(*) AS c, sum(v) AS s, avg(v) AS a
      FROM prepass_pressure_source GROUP BY k, v
      ORDER BY c DESC, k, v LIMIT 10) r;
SELECT analytics.convert_table('prepass_pressure_source', 'prepass_pressure');
DO $$
DECLARE
    profile jsonb;
BEGIN
    FOR attempt IN 1..2 LOOP
        profile := analytics.profile_query(
            'SELECT k, v, count(*) AS c, sum(v) AS s, avg(v) AS a
             FROM prepass_pressure GROUP BY k, v ORDER BY c DESC, k, v LIMIT 10');
        ASSERT profile->'rows' IS NOT DISTINCT FROM
            (SELECT rows FROM prepass_pressure_expected);
        ASSERT (profile#>>'{integer_prepass,used}')::boolean IS TRUE;
        ASSERT (profile#>>'{integer_prepass,cache_hit}')::boolean IS NOT DISTINCT FROM (attempt = 2);
    END LOOP;
END $$;
ROLLBACK;
