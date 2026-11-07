\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.profile_execution=on;
CREATE TABLE topk_nan_source AS
 SELECT i::bigint AS id,
        CASE WHEN i%11=0 THEN NULL ELSE i%7-3 END::integer AS k0,
        CASE WHEN i%17=0 THEN NULL
             WHEN i%23=0 THEN 'NaN'::double precision
             WHEN i%29=0 THEN 'Infinity'::double precision
             WHEN i%31=0 THEN '-Infinity'::double precision
             ELSE (i%13-6)::double precision END AS kf
 FROM generate_series(0,131071) i;
CREATE TEMP TABLE topk_nan_reference AS SELECT * FROM topk_nan_source;
SELECT analytics.convert_table('topk_nan_source','topk_nan_fixture');
DO $$
DECLARE direction text; nulls_position text; statement text; expected jsonb; result jsonb;
        scan_line text;
BEGIN
 FOREACH direction IN ARRAY ARRAY['ASC','DESC'] LOOP
  FOREACH nulls_position IN ARRAY ARRAY['FIRST','LAST'] LOOP
   statement:=format('SELECT id FROM topk_nan_fixture ORDER BY kf %s NULLS %s,k0 ASC NULLS FIRST,id LIMIT 100 OFFSET 37',direction,nulls_position);
   EXECUTE 'SELECT jsonb_agg(to_jsonb(q)) FROM ('||replace(statement,'topk_nan_fixture','topk_nan_reference')||') q' INTO expected;
   result:=analytics.profile_query(statement);
   ASSERT result->'rows'=expected, 'NaN TopK differs from native PostgreSQL';
   FOR scan_line IN SELECT regexp_split_to_table(result->>'execution_plan',E'\n') LOOP
    IF scan_line LIKE '%DataSourceExec:%' THEN
     ASSERT scan_line NOT LIKE '%DynamicFilter%', 'Unsafe float boundary reached the Parquet scan';
    END IF;
   END LOOP;
  END LOOP;
 END LOOP;
END $$;
ROLLBACK;
