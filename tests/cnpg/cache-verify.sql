\set ON_ERROR_STOP on
LOAD 'pg_lamina';
SET lamina.memory_limit_mb=64;
SET lamina.fair_spill_pool=on;
SET lamina.condition_cache=on;
SET lamina.condition_count_cache=off;
SET lamina.cache_limited_scans=off;
DO $$
DECLARE baseline jsonb; cold jsonb; warm jsonb; point jsonb;
BEGIN
 -- The persisted fixture has rows 0..1999999, with NULL at multiples of 17.
 baseline:=lamina.profile_query('SELECT count(*) AS n FROM engine_packed WHERE userid IS NULL');
 ASSERT baseline->'rows'='[{"n":117648}]'::jsonb;
 PERFORM set_config('lamina.condition_count_cache','on',false);
 cold:=lamina.profile_query('SELECT count(*) AS n FROM engine_packed WHERE userid IS NULL');
 warm:=lamina.profile_query('SELECT count(*) AS n FROM engine_packed WHERE userid IS NULL');
 ASSERT cold->'rows'=baseline->'rows' AND warm->'rows'=baseline->'rows';
 ASSERT (warm->'condition_cache'->>'hits')::bigint>0, 'positive count cache not exercised';
 ASSERT (warm->>'read_bytes')::bigint=0, 'cached count still reads segments';
 PERFORM set_config('lamina.cache_limited_scans','on',false);
 point:=lamina.profile_query('SELECT userid FROM engine_packed WHERE userid=1999998');
 ASSERT point->'rows'='[{"userid":1999998}]'::jsonb;
 ASSERT (point->'condition_cache'->>'scan_limits_removed')::bigint>0, 'bounded scan rewrite not exercised';
 -- Early termination must not certify unfinished ranges for a later count.
 point:=lamina.profile_query('SELECT 1 AS marker FROM engine_packed WHERE userid IS NOT NULL LIMIT 1');
 ASSERT point->'rows'='[{"marker":1}]'::jsonb;
 warm:=lamina.profile_query('SELECT count(*) AS n FROM engine_packed WHERE userid IS NOT NULL');
 ASSERT warm->'rows'='[{"n":1882352}]'::jsonb;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),'status','passed',
 'scope','Existing converted fixture: exact count reuse, bounded scan rewrite, and count after early termination',
 'condition_count_cache',current_setting('lamina.condition_count_cache'),
 'cache_limited_scans',current_setting('lamina.cache_limited_scans'));
