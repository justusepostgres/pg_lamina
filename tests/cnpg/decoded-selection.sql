\set ON_ERROR_STOP on
CREATE EXTENSION IF NOT EXISTS pg_analytics;
BEGIN;
CREATE TABLE decoded_selection_source AS SELECT i::bigint k,
 CASE WHEN i%4096=0 OR i=131073 THEN 'keep' ELSE 'discard' END marker,
 CASE WHEN i%7=0 THEN NULL ELSE repeat('long payload ',20)||i::text END payload
 FROM generate_series(1,131073) i;
CREATE TABLE decoded_selection_expected AS
 SELECT jsonb_build_array(jsonb_build_object('n',count(*),'s',sum(k),'m',min(payload))) rows
 FROM decoded_selection_source WHERE marker LIKE '%keep%';
SELECT analytics.convert_table('decoded_selection_source','decoded_selection_fixture');
COMMIT;
