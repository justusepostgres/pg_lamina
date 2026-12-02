\set ON_ERROR_STOP on
LOAD 'pg_lamina';
SET plpgsql.check_asserts=on;
SET lamina.condition_cache=on;
SET lamina.row_selection_cache=on;
SET lamina.decoded_selection_cache=on;
SET lamina.physical_plan_cache=on;
SET lamina.profile_execution=on;
SET lamina.encoded_counts=off;
SET lamina.exact_top_count=off;
DO $$ DECLARE p jsonb; plan text; BEGIN
 FOR attempt IN 1..4 LOOP
  p:=lamina.profile_query('SELECT count(*) n,sum(k) s,min(payload) m FROM decoded_selection_fixture WHERE marker LIKE ''%keep%''');
  ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM decoded_selection_expected),p::text;
  plan:=p->>'execution_plan';
  IF attempt=2 THEN
   ASSERT position('decoded_capture_files=2' in plan)>0,p::text;
  ELSIF attempt>=3 THEN
   ASSERT position('decoded_hit_files=2' in plan)>0,p::text;
   ASSERT position('file_streams_opened=0' in plan)>0,p::text;
  END IF;
 END LOOP;
END $$;
-- Disabling the cache releases resident data and preserves query results.
SET lamina.decoded_selection_cache=off;
DO $$ DECLARE p jsonb; BEGIN
 p:=lamina.profile_query('SELECT count(*) n,sum(k) s,min(payload) m FROM decoded_selection_fixture WHERE marker LIKE ''%keep%''');
 ASSERT (p->'rows') IS NOT DISTINCT FROM (SELECT rows FROM decoded_selection_expected),p::text;
 ASSERT (p->'cache_usage'->'decoded_selections'->>'owners')::int=0,p::text;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),
 'rows',(SELECT rows FROM decoded_selection_expected),
 'segments',(SELECT json_agg(json_build_array(s.ordinal,encode(sha256(s.data),'hex')) ORDER BY s.ordinal)
 FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id
 WHERE t.name='decoded_selection_fixture'));
