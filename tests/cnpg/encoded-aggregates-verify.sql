\set ON_ERROR_STOP on
LOAD 'pg_analytics';
SET analytics.memory_limit_mb=256;
SET analytics.encoded_counts=on;
SET analytics.physical_plan_cache=on;
DO $$ DECLARE p jsonb; expected record; sql text; BEGIN
 ASSERT to_regclass('encoded_native_source') IS NULL;
 ASSERT (SELECT count(*) FROM encoded_native_expected)=2;
 ASSERT NOT EXISTS (
  (SELECT s.ordinal,encode(sha256(s.data),'hex') FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
   WHERE t.name='encoded_native_fixture' EXCEPT SELECT ordinal,sha256 FROM encoded_native_segments)
  UNION ALL
  (SELECT ordinal,sha256 FROM encoded_native_segments EXCEPT
   SELECT s.ordinal,encode(sha256(s.data),'hex') FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
   WHERE t.name='encoded_native_fixture')
 );
 FOR expected IN SELECT * FROM encoded_native_expected LOOP
  sql:=CASE expected.kind WHEN 'scalar_sum_count' THEN
   'SELECT SUM(k) AS total,COUNT(k) AS nonnull,COUNT(*) AS n FROM encoded_native_fixture'
   ELSE 'SELECT k,COUNT(*) AS n FROM encoded_native_fixture GROUP BY k ORDER BY n DESC,k ASC NULLS FIRST' END;
  FOR attempt IN 1..3 LOOP
   p:=analytics.profile_query(sql);
   ASSERT p->'rows'=expected.rows;
   IF attempt>1 THEN
    ASSERT (p->'encoded_counts'->>'used')::boolean;
    ASSERT p->'encoded_counts'->>'kind'=expected.kind;
    ASSERT NOT (p->'physical_plan_cache'->>'hit')::boolean;
   END IF;
  END LOOP;
 END LOOP;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),
 'rows',(SELECT json_agg(e ORDER BY kind) FROM encoded_native_expected e),
 'segments',(SELECT json_agg(s ORDER BY ordinal) FROM encoded_native_segments s));
