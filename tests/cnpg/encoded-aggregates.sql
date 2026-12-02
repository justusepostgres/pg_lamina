\set ON_ERROR_STOP on
CREATE EXTENSION IF NOT EXISTS pg_lamina;
BEGIN;
CREATE TABLE encoded_native_source AS
 SELECT CASE WHEN i%7=0 THEN NULL ELSE (i%17-5)::smallint END AS k
 FROM generate_series(1,131073) i;
CREATE TABLE encoded_native_expected AS
 SELECT 'scalar_sum_count'::text AS kind,
 jsonb_build_array(jsonb_build_object('total',sum(k),'nonnull',count(k),'n',count(*))) AS rows
 FROM encoded_native_source
 UNION ALL
 SELECT 'grouped_count',jsonb_agg(jsonb_strip_nulls(jsonb_build_object('k',k,'n',n)) ORDER BY n DESC,k ASC NULLS FIRST)
 FROM (SELECT k,count(*) AS n FROM encoded_native_source GROUP BY k) q;
SELECT lamina.convert_table('encoded_native_source','encoded_native_fixture');
CREATE TABLE encoded_native_segments AS
 SELECT s.ordinal,encode(sha256(s.data),'hex') AS sha256
 FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id
 WHERE t.name='encoded_native_fixture';
COMMIT;
