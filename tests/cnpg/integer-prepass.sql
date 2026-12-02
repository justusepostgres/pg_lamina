\set ON_ERROR_STOP on
CREATE EXTENSION IF NOT EXISTS pg_analytics;
BEGIN;
CREATE TABLE integer_cnpg_source AS SELECT
 CASE WHEN i%19=0 THEN NULL WHEN i%10=0 THEN (i%17)::bigint ELSE i::bigint END k,
 (i%13)::bigint v FROM generate_series(1,131073) i;
CREATE TABLE integer_cnpg_expected AS
 SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(r)) ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST) rows
 FROM (SELECT k,v,count(*) c,sum(v) s,avg(v) a FROM integer_cnpg_source
 GROUP BY k,v ORDER BY c DESC,k NULLS FIRST,v NULLS FIRST LIMIT 7) r;
SELECT analytics.convert_table('integer_cnpg_source','integer_cnpg_fixture');
CREATE TABLE integer_cnpg_segments AS SELECT s.ordinal,encode(sha256(s.data),'hex') sha256
 FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id
 WHERE t.name='integer_cnpg_fixture';
COMMIT;
