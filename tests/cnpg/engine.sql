\set ON_ERROR_STOP on
CREATE EXTENSION pg_analytics;
CREATE TABLE engine_expected (name text PRIMARY KEY, statement text NOT NULL, result jsonb NOT NULL);
CREATE TABLE engine_packed_source AS
 SELECT (i%1024)::integer AS regionid,
        CASE WHEN i%17=0 THEN NULL ELSE i END::bigint AS userid
 FROM generate_series(0,1999999) i;
DO $$
DECLARE q text; expected jsonb; n integer:=0;
BEGIN
 FOREACH q IN ARRAY ARRAY[
  'SELECT regionid,count(DISTINCT userid) AS u FROM engine_packed_source GROUP BY regionid ORDER BY u DESC,regionid LIMIT 10',
  'SELECT userid,regionid,count(*) AS c,sum(regionid) AS s,avg(regionid) AS a FROM engine_packed_source GROUP BY userid,regionid ORDER BY c DESC,userid NULLS FIRST,regionid LIMIT 10'
 ] LOOP
  n:=n+1;
  EXECUTE 'SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(q))) FROM ('||q||') q' INTO expected;
  INSERT INTO engine_expected VALUES ('packed-'||n,replace(q,'engine_packed_source','engine_packed'),expected);
 END LOOP;
END $$;
SELECT analytics.convert_table('engine_packed_source','engine_packed');
CREATE TABLE engine_nan_source AS
 SELECT i::bigint AS id, CASE WHEN i%11=0 THEN NULL ELSE i%7-3 END::integer AS k0,
        CASE WHEN i%17=0 THEN NULL WHEN i%23=0 THEN 'NaN'::double precision
             WHEN i%29=0 THEN 'Infinity'::double precision WHEN i%31=0 THEN '-Infinity'::double precision
             ELSE (i%13-6)::double precision END AS kf
 FROM generate_series(0,131071) i;
DO $$
DECLARE direction text; nulls_position text; q text; expected jsonb;
BEGIN
 FOREACH direction IN ARRAY ARRAY['ASC','DESC'] LOOP
  FOREACH nulls_position IN ARRAY ARRAY['FIRST','LAST'] LOOP
   q:=format('SELECT id FROM engine_nan_source ORDER BY kf %s NULLS %s,k0 ASC NULLS FIRST,id LIMIT 100 OFFSET 37',direction,nulls_position);
   EXECUTE 'SELECT jsonb_agg(to_jsonb(q)) FROM ('||q||') q' INTO expected;
   INSERT INTO engine_expected VALUES ('nan-'||direction||'-'||nulls_position,replace(q,'engine_nan_source','engine_nan'),expected);
  END LOOP;
 END LOOP;
END $$;
SELECT analytics.convert_table('engine_nan_source','engine_nan');
CREATE TABLE engine_segment_expected AS
 SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') AS sha256
 FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id;
