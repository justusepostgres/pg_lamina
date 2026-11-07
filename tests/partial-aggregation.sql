\set ON_ERROR_STOP on
LOAD 'pg_analytics';
DO $$ BEGIN
 ASSERT current_setting('analytics.partial_aggregation_probe_rows')='100000';
 ASSERT current_setting('analytics.partial_aggregation_probe_percent')='80';
END $$;
CREATE TABLE aggregation_policy_source(id bigint, gid bigint, label text);
INSERT INTO aggregation_policy_source
SELECT i,i%131073,CASE WHEN i%11=0 THEN NULL ELSE '群-'||(i%17) END
FROM generate_series(1,262146) i;
CREATE TEMP TABLE aggregation_expected AS
SELECT jsonb_build_array(jsonb_build_object('groups',count(DISTINCT gid),
 'row_count',count(*),'total',sum(id),'nonnull',count(label))) AS rows
FROM aggregation_policy_source;
SELECT analytics.convert_table('aggregation_policy_source','aggregation_policy_data');
SET analytics.plan_cache=on;
DO $$
DECLARE probe_rows integer; probe_percent integer; first_result jsonb; hit jsonb;
 sql text:='SELECT count(*) AS groups,sum(c) AS row_count,sum(s) AS total,sum(n) AS nonnull FROM (SELECT gid,count(*) AS c,sum(id) AS s,count(label) AS n FROM aggregation_policy_data GROUP BY gid) q';
BEGIN
 FOREACH probe_rows IN ARRAY ARRAY[1,8192,100000] LOOP
  FOREACH probe_percent IN ARRAY ARRAY[0,50,80,100] LOOP
   PERFORM set_config('analytics.partial_aggregation_probe_rows',probe_rows::text,false);
   PERFORM set_config('analytics.partial_aggregation_probe_percent',probe_percent::text,false);
   first_result:=analytics.profile_query(sql);
   ASSERT NOT (first_result->>'plan_cache_hit')::boolean;
   ASSERT first_result->'rows'=(SELECT rows FROM aggregation_expected);
   hit:=analytics.profile_query(sql);
   ASSERT (hit->>'plan_cache_hit')::boolean;
   ASSERT hit->'rows'=first_result->'rows';
  END LOOP;
 END LOOP;
 BEGIN
  PERFORM set_config('analytics.partial_aggregation_probe_rows','0',false);
  RAISE EXCEPTION 'accepted out-of-range rows';
 EXCEPTION WHEN invalid_parameter_value THEN NULL;
 END;
 BEGIN
  PERFORM set_config('analytics.partial_aggregation_probe_percent','101',false);
  RAISE EXCEPTION 'accepted out-of-range percent';
 EXCEPTION WHEN invalid_parameter_value THEN NULL;
 END;
END $$;
RESET analytics.partial_aggregation_probe_rows;
RESET analytics.partial_aggregation_probe_percent;
DELETE FROM analytics.tables WHERE name='aggregation_policy_data';
