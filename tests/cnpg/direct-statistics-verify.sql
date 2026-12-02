\set ON_ERROR_STOP on
LOAD 'pg_analytics';
SET analytics.memory_limit_mb=256;
SET analytics.encoded_counts=on;
SET analytics.physical_plan_cache=on;
SET analytics.direct_statistics=on;
-- No writes: this same verifier must run on primary, standby and recovered data.
DO $$ DECLARE p jsonb; expected record; sql text; BEGIN
 ASSERT to_regclass('direct_native_source') IS NULL;
 ASSERT to_regclass('direct_native_nulls') IS NULL;
 ASSERT to_regclass('direct_native_empty') IS NULL;
 ASSERT (SELECT count(*) FROM direct_native_expected)=3;
 ASSERT NOT EXISTS (
  (SELECT t.name,s.ordinal,encode(sha256(s.data),'hex')
   FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
   WHERE t.name IN ('direct_native_fixture','direct_native_nulls','direct_native_empty')
   EXCEPT SELECT name,ordinal,sha256 FROM direct_native_segments)
  UNION ALL
  (SELECT name,ordinal,sha256 FROM direct_native_segments EXCEPT
   SELECT t.name,s.ordinal,encode(sha256(s.data),'hex')
   FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
   WHERE t.name IN ('direct_native_fixture','direct_native_nulls','direct_native_empty'))
 );
 FOR expected IN SELECT * FROM direct_native_expected LOOP
  sql:=format('SELECT SUM(a) AS sa,SUM(b) AS sb,COUNT(a) AS ca,COUNT(b) AS cb,COUNT(*) AS n,AVG(b) AS avgb FROM %I',expected.fixture);
  PERFORM set_config('analytics.direct_statistics','off',false);
  p:=analytics.profile_query(sql);
  ASSERT p->'rows'=expected.rows,expected.fixture||': histogram result mismatch';
  PERFORM set_config('analytics.direct_statistics','on',false);
  FOR attempt IN 1..3 LOOP
   p:=analytics.profile_query(sql);
   ASSERT p->'rows'=expected.rows,expected.fixture||': direct result mismatch';
   IF attempt>1 AND expected.admitted THEN
    ASSERT (p->'encoded_counts'->>'used')::boolean,expected.fixture||': direct path not used';
    ASSERT p->'encoded_counts'->>'kind'='direct_sum_count_avg';
    ASSERT NOT (p->'physical_plan_cache'->>'hit')::boolean;
   END IF;
  END LOOP;
 END LOOP;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),
 'read_only',current_setting('transaction_read_only'),
 'rows',(SELECT json_agg(e ORDER BY fixture) FROM direct_native_expected e),
 'segments',(SELECT json_agg(s ORDER BY name,ordinal) FROM direct_native_segments s));
