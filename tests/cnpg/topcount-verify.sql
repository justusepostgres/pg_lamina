\set ON_ERROR_STOP on
LOAD 'pg_lamina';
SET lamina.memory_limit_mb=64;
SET lamina.exact_top_count=on;
DO $$ DECLARE p jsonb; BEGIN
 ASSERT to_regclass('topcount_source') IS NOT NULL;
 ASSERT (SELECT count(*) FROM topcount_expected)=1;
 ASSERT NOT EXISTS (
  (SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id
   EXCEPT SELECT name,ordinal,sha256 FROM topcount_segments)
  UNION ALL
  (SELECT name,ordinal,sha256 FROM topcount_segments
   EXCEPT SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id)
 );
 p:=lamina.profile_query('SELECT tag,count(*) AS n FROM topcount_fixture GROUP BY tag ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3');
 ASSERT p->'rows'=(SELECT rows FROM topcount_expected);
 ASSERT (p->'exact_top_count'->>'used')::boolean;
 ASSERT (p->'exact_top_count'->>'passes')::int=2;
 ASSERT (p->'exact_top_count'->>'kth_exact_count')::bigint > (p->'exact_top_count'->>'exclusion_bound')::bigint;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),
 'rows',(SELECT rows FROM topcount_expected),
 'segments',(SELECT json_agg(s ORDER BY name,ordinal) FROM topcount_segments s));
