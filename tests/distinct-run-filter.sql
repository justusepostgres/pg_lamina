\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.distinct_run_filter = on;
CREATE TABLE run_probe_input(k bigint, other smallint);
INSERT INTO run_probe_input SELECT CASE WHEN i > 8000 AND i % 2 = 0 THEN NULL ELSE (i / 50)::bigint END, (i % 3)::smallint FROM generate_series(1,10000) i;
SELECT analytics.convert_table('run_probe_input','run_probe');
DO $$
DECLARE
  p jsonb;
BEGIN
  p := analytics.profile_query('SELECT count(DISTINCT k) n FROM run_probe');
  IF p->'rows' <> '[{"n":200}]'::jsonb OR p#>>'{cache_usage,distinct_run_filter}' IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION 'wrong distinct count or missing filter: %',p->'rows';
  END IF;
  p := analytics.profile_query('SELECT count(DISTINCT k) n, count(*) total FROM run_probe');
  IF p->'rows' <> '[{"n":200,"total":10000}]'::jsonb OR p#>>'{cache_usage,distinct_run_filter}' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'mixed aggregate changed: %',p->'rows';
  END IF;
  p := analytics.profile_query('SELECT count(DISTINCT k) n FROM run_probe WHERE k > 1000');
  IF p->'rows' <> '[{"n":0}]'::jsonb OR p#>>'{cache_usage,distinct_run_filter}' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'filtered count changed: %',p->'rows';
  END IF;
  p := analytics.profile_query('SELECT count(DISTINCT other) n FROM run_probe');
  IF p->'rows' <> '[{"n":3}]'::jsonb OR p#>>'{cache_usage,distinct_run_filter}' IS DISTINCT FROM 'false' THEN
    RAISE EXCEPTION 'unexpected smallint plan: %',p->'rows';
  END IF;
END $$;
CREATE TABLE run_probe_index(k bigint);
INSERT INTO run_probe_index SELECT i / 100 FROM generate_series(1,1000) i;
SET LOCAL analytics.distinct_column = 'k';
SELECT analytics.convert_table('run_probe_index','run_probe_index');
DO $$
DECLARE p jsonb := analytics.profile_query('SELECT count(DISTINCT k) n FROM run_probe_index');
BEGIN
  IF p->'rows' <> '[{"n":11}]'::jsonb OR p#>>'{cache_usage,distinct_run_filter}' IS DISTINCT FROM 'false'
      OR p#>>'{cache_usage,sealed_distinct}' IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION 'expected exact integer index: %',p->'cache_usage';
  END IF;
END $$;
ROLLBACK;
