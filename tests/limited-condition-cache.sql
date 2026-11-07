\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
DO $$ BEGIN
 ASSERT current_setting('analytics.cache_limited_scans')='off';
END $$;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=off;
CREATE TABLE limited_condition_source AS
 SELECT i::bigint AS id, CASE WHEN i=262145 THEN 'needle/'||i::text ELSE md5(i::text) END AS payload
 FROM generate_series(1,262145) i;
CREATE TEMP TABLE limited_condition_expected AS
 SELECT count(*) AS n FROM limited_condition_source WHERE payload LIKE '%a%';
CREATE TEMP TABLE limited_condition_ordered AS
 SELECT id FROM limited_condition_source WHERE payload LIKE '%a%' ORDER BY id LIMIT 3 OFFSET 7;
SELECT analytics.convert_table('limited_condition_source','limited_condition_fixture');
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT p->'rows'='[{"id":262145}]'::jsonb;
 ASSERT (p->'condition_cache'->>'scan_limits_removed')::int=0;
END $$;
SET LOCAL analytics.cache_limited_scans=on;
DO $$ DECLARE cold jsonb; warm jsonb; BEGIN
 cold:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 warm:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT cold->'rows'='[{"id":262145}]'::jsonb;
 ASSERT cold->'rows'=warm->'rows';
 ASSERT (cold->'condition_cache'->>'scan_limits_removed')::int>0;
 ASSERT (warm->'condition_cache'->>'hits')::int>0;
 ASSERT (warm->>'read_bytes')::bigint < (cold->>'read_bytes')::bigint;
END $$;
-- Cancellation must not make any unfinished range look empty.
DO $$ DECLARE p jsonb; n int; rewrites int:=0; BEGIN
 FOREACH n IN ARRAY ARRAY[0,1,17] LOOP
  p:=analytics.profile_query(format('SELECT 1 AS marker FROM limited_condition_fixture WHERE payload LIKE ''%%a%%'' LIMIT %s',n));
  ASSERT jsonb_array_length(p->'rows')=n;
  rewrites:=rewrites+(p->'condition_cache'->>'scan_limits_removed')::int;
  p:=analytics.profile_query('SELECT count(*) AS n FROM limited_condition_fixture WHERE payload LIKE ''%a%''');
  ASSERT (p->'rows'->0->>'n')::bigint=(SELECT e.n FROM limited_condition_expected e);
 END LOOP;
 ASSERT rewrites>0, 'early-stop controls never exercised the rewrite';
 p:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%a%'' ORDER BY id LIMIT 3 OFFSET 7');
 ASSERT p->'rows'=(SELECT jsonb_agg(jsonb_build_object('id',id) ORDER BY id) FROM limited_condition_ordered);
END $$;
SAVEPOINT before_replace;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='limited_condition_fixture') AND ordinal=2)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='limited_condition_fixture') AND ordinal=0;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT jsonb_array_length(p->'rows')=2, 'stale negative range after replacement';
 ASSERT (p->'condition_cache'->>'hits')::int=0;
END $$;
ROLLBACK TO before_replace;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT p->'rows'='[{"id":262145}]'::jsonb;
 ASSERT (p->'condition_cache'->>'hits')::int=0;
END $$;
SET LOCAL analytics.condition_cache=off;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT id FROM limited_condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT p->'rows'='[{"id":262145}]'::jsonb;
 ASSERT (p->'condition_cache'->>'scan_limits_removed')::int=0;
 ASSERT (p->'condition_cache'->>'hits')::int=0;
END $$;
ROLLBACK;
