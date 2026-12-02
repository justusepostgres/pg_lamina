\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.grouped_distinct_lists = off;
SET LOCAL analytics.grouped_distinct_pairs = '["r","u"]';
CREATE TABLE pair_source AS
SELECT CASE WHEN i%9=0 THEN NULL ELSE (i%6-3)::integer END r,
       CASE WHEN i%6=5 THEN NULL WHEN i%31=0 THEN '-9223372036854775808'::bigint
            WHEN i%47=0 THEN '9223372036854775807'::bigint ELSE (i%203)::bigint END u,
       (i%5)::integer flag
FROM generate_series(1,270000) i;
CREATE TEMP TABLE pair_ref AS SELECT r,count(DISTINCT u) AS n FROM pair_source GROUP BY r;
CREATE TEMP TABLE pair_filtered_ref AS SELECT r,count(DISTINCT u) AS n FROM pair_source WHERE flag=1 GROUP BY r;
CREATE TEMP TABLE pair_mixed_ref AS SELECT r,count(DISTINCT u) AS n,count(*) AS total FROM pair_source GROUP BY r;
SELECT analytics.convert_table('pair_source','pairs');
CREATE FUNCTION pg_temp.check_pairs(expect_prepared boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p jsonb; expected jsonb; kept bigint;
BEGIN
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t)) ORDER BY r NULLS FIRST) INTO expected FROM pair_ref t;
    p := analytics.profile_query('SELECT r,count(DISTINCT u) AS n FROM pairs GROUP BY r ORDER BY r NULLS FIRST');
    ASSERT p->'rows' = expected;
    kept := (p#>>'{cache_usage,grouped_distinct_lists,prepared_pairs}')::bigint;
    ASSERT (kept IS NOT NULL) = expect_prepared;
    IF expect_prepared THEN
        ASSERT kept BETWEEN 1 AND 269999;
        ASSERT (p#>>'{cache_usage,grouped_distinct_lists,rows}')::bigint=270000;
    END IF;
END $$;
SELECT pg_temp.check_pairs(true);
SET LOCAL analytics.use_grouped_distinct_pairs=off;
SELECT pg_temp.check_pairs(false);
SET LOCAL analytics.use_grouped_distinct_pairs=on;
DO $$ DECLARE p jsonb; BEGIN
    p := analytics.profile_query('SELECT r,count(DISTINCT u) AS n FROM pairs WHERE flag=1 GROUP BY r ORDER BY r NULLS FIRST');
    ASSERT p->'rows' = (SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t)) ORDER BY r NULLS FIRST) FROM pair_filtered_ref t);
    ASSERT p#>'{cache_usage,grouped_distinct_lists,prepared_pairs}' IS NULL;
    p := analytics.profile_query('SELECT r,count(DISTINCT u) AS n,count(*) AS total FROM pairs GROUP BY r ORDER BY r NULLS FIRST');
    ASSERT p->'rows' = (SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t)) ORDER BY r NULLS FIRST) FROM pair_mixed_ref t);
    ASSERT p#>'{cache_usage,grouped_distinct_lists,prepared_pairs}' IS NULL;
END $$;
-- One visible segment without a usable header requires ordinary aggregation over all rows.
UPDATE analytics.segments SET data=set_byte(data,4,0)
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='pairs') AND ordinal=1;
SELECT pg_temp.check_pairs(false);
CREATE TABLE empty_pair_source(r int,u bigint);
SELECT analytics.convert_table('empty_pair_source','empty_pairs');
DO $$ DECLARE p jsonb; BEGIN
    p := analytics.profile_query('SELECT r,count(DISTINCT u) n FROM empty_pairs GROUP BY r');
    ASSERT p->'rows'='[]'::jsonb;
    ASSERT (p#>>'{cache_usage,grouped_distinct_lists,prepared_pairs}')::int=0;
END $$;
-- A partial pair collection must release its reservation before the ordinary scan.
CREATE TABLE pair_pressure_source AS SELECT 1::int r,(i%32768)::bigint u FROM generate_series(1,2700000) i;
SELECT analytics.convert_table('pair_pressure_source','pair_pressure');
SET LOCAL analytics.query_workers=1;
DO $$
DECLARE
  v jsonb;
  budget integer;
BEGIN
  FOREACH budget IN ARRAY ARRAY[64,8,64] LOOP
    PERFORM set_config('analytics.memory_limit_mb',budget::text,true);
    v:=analytics.profile_query('SELECT r,count(DISTINCT u) AS n FROM pair_pressure GROUP BY r');
    ASSERT v->'rows'='[{"r":1,"n":32768}]'::jsonb;
    ASSERT ((v#>>'{cache_usage,grouped_distinct_lists,prepared_pairs}') IS NOT NULL) = (budget=64);
  END LOOP;
END $$;
ROLLBACK;
