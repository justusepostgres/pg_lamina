\set ON_ERROR_STOP on
LOAD 'pg_lamina';
SET lamina.memory_limit_mb=64;
SET lamina.fair_spill_pool=on;
SET lamina.profile_execution=on;
DO $$
DECLARE fixture record; profile jsonb; scan_line text;
BEGIN
 ASSERT (SELECT count(*) FROM engine_expected)=6;
 ASSERT to_regclass('engine_packed_source') IS NOT NULL AND to_regclass('engine_nan_source') IS NOT NULL;
 ASSERT NOT EXISTS (
  (SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id
   EXCEPT SELECT name,ordinal,sha256 FROM engine_segment_expected)
  UNION ALL
  (SELECT name,ordinal,sha256 FROM engine_segment_expected
   EXCEPT SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id)
 );
 FOR fixture IN SELECT * FROM engine_expected ORDER BY name LOOP
  PERFORM set_config('lamina.packed_spill_sort','off',true);
  profile:=lamina.profile_query(fixture.statement);
  ASSERT profile->'rows'=fixture.result, 'Baseline differs from native oracle: '||fixture.name;
  ASSERT (profile->'packed_spill_sort'->>'attempts')::bigint=0;
  PERFORM set_config('lamina.packed_spill_sort','on',true);
  profile:=lamina.profile_query(fixture.statement);
  ASSERT profile->'rows'=fixture.result, 'Candidate differs from native oracle: '||fixture.name;
  IF fixture.name LIKE 'packed-%' THEN
   ASSERT (profile->'packed_spill_sort'->>'used')::bigint>0, 'Packed sort not exercised: '||fixture.name;
  ELSE
   FOR scan_line IN SELECT regexp_split_to_table(profile->>'execution_plan',E'\n') LOOP
    IF scan_line LIKE '%DataSourceExec:%' THEN
     ASSERT scan_line NOT LIKE '%DynamicFilter%', 'Unsafe floating filter reached scan';
    END IF;
   END LOOP;
  END IF;
 END LOOP;
END $$;
SELECT json_build_object('recovery',pg_is_in_recovery(),'version',(SELECT extversion FROM pg_extension WHERE extname='pg_lamina'),
 'cases',(SELECT count(*) FROM engine_expected),
 'segments',(SELECT json_agg(json_build_object('name',t.name,'ordinal',s.ordinal,'sha256',encode(sha256(s.data),'hex')) ORDER BY t.name,s.ordinal)
   FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id));
