\set ON_ERROR_STOP on
CREATE EXTENSION IF NOT EXISTS pg_analytics;
BEGIN;
CREATE TABLE direct_native_source AS
 SELECT CASE WHEN i%7=0 THEN NULL ELSE (i%23-7)::smallint END a,
        CASE WHEN i%5=0 THEN NULL ELSE 20::integer END b
 FROM generate_series(1,131073) i;
CREATE TABLE direct_native_nulls AS
 SELECT NULL::smallint a,NULL::integer b FROM generate_series(1,131073);
CREATE TABLE direct_native_empty(a smallint,b integer);
-- Keep an independent heap oracle before conversion consumes the source tables.
CREATE TABLE direct_native_expected AS
 SELECT 'direct_native_fixture'::text AS fixture,true AS admitted,
 jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
 'sa',sum(a),'sb',sum(b),'ca',count(a),'cb',count(b),'n',count(*),'avgb',avg(b)))) AS rows
 FROM direct_native_source
 UNION ALL
 SELECT 'direct_native_nulls',true,
 jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
 'sa',sum(a),'sb',sum(b),'ca',count(a),'cb',count(b),'n',count(*),'avgb',avg(b))))
 FROM direct_native_nulls
 UNION ALL
 SELECT 'direct_native_empty',false,
 jsonb_build_array(jsonb_strip_nulls(jsonb_build_object(
 'sa',sum(a),'sb',sum(b),'ca',count(a),'cb',count(b),'n',count(*),'avgb',avg(b))))
 FROM direct_native_empty;
SELECT analytics.convert_table('direct_native_source','direct_native_fixture');
SELECT analytics.convert_table('direct_native_nulls','direct_native_nulls');
SELECT analytics.convert_table('direct_native_empty','direct_native_empty');
CREATE TABLE direct_native_segments AS
 SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') AS sha256
 FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
 WHERE t.name IN ('direct_native_fixture','direct_native_nulls','direct_native_empty');
COMMIT;
