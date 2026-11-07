\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.memory_limit_mb=64;
SET LOCAL analytics.fair_spill_pool=on;
CREATE TABLE packed_spill_source AS
 SELECT (i%1024)::integer AS regionid,
        CASE WHEN i%17=0 THEN NULL ELSE i END::bigint AS userid
 FROM generate_series(0,1999999) i;
-- Conversion deliberately removes the heap source; retain a separate oracle.
CREATE TEMP TABLE packed_spill_reference AS SELECT * FROM packed_spill_source;
SELECT analytics.convert_table('packed_spill_source','packed_spill_fixture');
DO $$
DECLARE query_text text; reference_text text; expected jsonb; baseline jsonb; candidate jsonb; after_disabled jsonb;
BEGIN
 FOR query_text IN SELECT unnest(ARRAY[
  'SELECT regionid,count(DISTINCT userid) AS u FROM packed_spill_fixture GROUP BY regionid ORDER BY u DESC,regionid LIMIT 10',
  'SELECT userid,regionid,count(*) AS c,sum(regionid) AS s,avg(regionid) AS a FROM packed_spill_fixture GROUP BY userid,regionid ORDER BY c DESC,userid NULLS FIRST,regionid LIMIT 10'
 ]) LOOP
  reference_text:=replace(query_text,'packed_spill_fixture','packed_spill_reference');
  -- The Arrow JSON writer omits null fields; compare the same representation.
  EXECUTE 'SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(q))) FROM ('||reference_text||') q' INTO expected;
  PERFORM set_config('analytics.packed_spill_sort','off',true);
  baseline:=analytics.profile_query(query_text);
  ASSERT baseline->'rows'=expected, 'baseline differs from PostgreSQL reference';
  ASSERT (baseline->'packed_spill_sort'->>'attempts')::bigint=0;
  PERFORM set_config('analytics.packed_spill_sort','on',true);
  FOR iteration IN 1..2 LOOP
   candidate:=analytics.profile_query(query_text);
   ASSERT candidate->'rows'=expected, 'packed spill result differs from PostgreSQL reference';
   ASSERT (candidate->'packed_spill_sort'->>'used')::bigint>0, 'packed spill path was not exercised';
  END LOOP;
  PERFORM set_config('analytics.packed_spill_sort','off',true);
  after_disabled:=analytics.profile_query(query_text);
  ASSERT after_disabled->'rows'=expected;
  ASSERT (after_disabled->'packed_spill_sort'->>'attempts')::bigint=0, 'enabled state leaked into next query';
 END LOOP;
END $$;
ROLLBACK;
