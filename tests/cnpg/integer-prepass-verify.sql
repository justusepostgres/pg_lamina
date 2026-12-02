\set ON_ERROR_STOP on
LOAD 'pg_lamina';
SET plpgsql.check_asserts=on;
SET lamina.memory_limit_mb=256;
SET lamina.integer_prepass_min_rows=0;
SET lamina.physical_plan_cache=on;
-- This verifier performs no writes, so it can also run on a standby or restore.
DO $$ DECLARE p jsonb; expected jsonb; sql text; BEGIN
 ASSERT to_regclass('integer_cnpg_source') IS NOT NULL;
 ASSERT (SELECT count(*) FROM integer_cnpg_expected)=1;
 ASSERT (SELECT count(*) FROM integer_cnpg_segments)=2;
 ASSERT NOT EXISTS (
  (SELECT s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t
   JOIN lamina.segments s ON s.table_id=t.id WHERE t.name='integer_cnpg_fixture'
   EXCEPT SELECT ordinal,sha256 FROM integer_cnpg_segments)
  UNION ALL
  (SELECT ordinal,sha256 FROM integer_cnpg_segments EXCEPT
   SELECT s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t
   JOIN lamina.segments s ON s.table_id=t.id WHERE t.name='integer_cnpg_fixture')
 );
 SELECT rows INTO STRICT expected FROM integer_cnpg_expected;
 sql:='SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cnpg_fixture GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7';
 PERFORM set_config('lamina.integer_prepass','off',false);
 p:=lamina.profile_query(sql);
 ASSERT (p->'rows') IS NOT DISTINCT FROM expected,p::text;
 PERFORM set_config('lamina.integer_prepass','on',false);
 FOR attempt IN 1..3 LOOP
  p:=lamina.profile_query(sql);
  ASSERT (p->'rows') IS NOT DISTINCT FROM expected,p::text;
  ASSERT (p->'integer_prepass'->>'used') IS NOT DISTINCT FROM 'true',p::text;
  IF current_setting('lamina.integer_prepass_cache', true) = 'on' THEN
   ASSERT (p->'integer_prepass'->>'cache_published')::boolean IS NOT DISTINCT FROM (attempt=1),p::text;
   ASSERT (p->'integer_prepass'->>'cache_hit')::boolean IS NOT DISTINCT FROM (attempt>1),p::text;
   ASSERT (p->'cache_usage'->'integer_keys'->>'accounted_bytes')::bigint BETWEEN 1 AND 1048576,p::text;
  END IF;
  ASSERT (p->'physical_plan_cache'->>'hit') IS NOT DISTINCT FROM 'false',p::text;
 END LOOP;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),
 'read_only',current_setting('transaction_read_only'),
 'expected',(SELECT rows FROM integer_cnpg_expected),
 'segments',(SELECT json_agg(s ORDER BY ordinal) FROM integer_cnpg_segments s));
