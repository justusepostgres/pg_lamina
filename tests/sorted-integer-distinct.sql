\set ON_ERROR_STOP on
BEGIN;
CREATE FUNCTION pg_temp.check_count(q text, expected bigint, fast boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p jsonb := analytics.profile_query(q);
BEGIN
    ASSERT (p->'rows'->0->>'n')::bigint IS NOT DISTINCT FROM expected, p::text;
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean IS NOT DISTINCT FROM fast, p::text;
END $$;
CREATE TABLE run_heap(k bigint, tie integer);
INSERT INTO run_heap SELECT CASE WHEN i=1 THEN '-9223372036854775808'::bigint
    WHEN i<=262150 THEN 7 WHEN i=262151 THEN '9223372036854775807'::bigint END,i
    FROM generate_series(1,262155) i;
SET LOCAL analytics.integer_frequency_columns='["tie","k"]';
SELECT analytics.convert_table_sorted('run_heap','run_keys',ARRAY['k','tie']);
SELECT pg_temp.check_count('SELECT count(DISTINCT k) AS n FROM run_keys',3,true);
SELECT pg_temp.check_count('SELECT count(DISTINCT k) AS n FROM run_keys WHERE k>0',2,false);
SELECT pg_temp.check_count('SELECT count(DISTINCT tie) AS n FROM run_keys',262155,false);
-- Duplicate a nonconstant segment. Overlapping value ranges must trigger a scan.
INSERT INTO analytics.segments(table_id,ordinal,data)
SELECT table_id,3,data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='run_keys') AND ordinal=0;
SELECT pg_temp.check_count('SELECT count(DISTINCT k) AS n FROM run_keys',3,false);
RESET analytics.integer_frequency_columns;
CREATE TABLE run_null(k smallint);
INSERT INTO run_null VALUES(NULL),(NULL);
SELECT analytics.convert_table_sorted('run_null','null_keys',ARRAY['k']);
SELECT pg_temp.check_count('SELECT count(DISTINCT k) AS n FROM null_keys',0,true);
CREATE TABLE run_empty(k integer);
SELECT analytics.convert_table_sorted('run_empty','empty_keys',ARRAY['k']);
SELECT pg_temp.check_count('SELECT count(DISTINCT k) AS n FROM empty_keys',0,true);
-- A long value spans several segments. Empty text contributes one value and NULL contributes none.
CREATE TABLE run_text(word text);
INSERT INTO run_text SELECT CASE WHEN i=1 THEN '' WHEN i=2 THEN 'α'
    WHEN i<=262155 THEN repeat('β',200) ELSE NULL END FROM generate_series(1,262160) i;
SELECT analytics.convert_table_sorted('run_text','text_keys',ARRAY['word']);
SELECT pg_temp.check_count('SELECT count(DISTINCT word) n FROM text_keys',3,true);
SELECT pg_temp.check_count('SELECT count(DISTINCT word) n FROM text_keys WHERE length(word)>0',2,false);
-- A matching ordinal from another conversion cannot supply a boundary delta.
CREATE TABLE replacement(word text);
INSERT INTO replacement SELECT 'other' FROM generate_series(1,131073);
SELECT analytics.convert_table_sorted('replacement','replacement_keys',ARRAY['word']);
SAVEPOINT swapped;
UPDATE analytics.segments dst SET data=src.data
FROM analytics.segments src
WHERE dst.table_id=(SELECT id FROM analytics.tables WHERE name='text_keys')
  AND src.table_id=(SELECT id FROM analytics.tables WHERE name='replacement_keys')
  AND src.ordinal=1 AND dst.ordinal=1;
SELECT pg_temp.check_count('SELECT count(DISTINCT word) n FROM text_keys',4,false);
ROLLBACK TO swapped;
UPDATE analytics.segments SET ordinal=4 WHERE ordinal=0 AND table_id=(SELECT id FROM analytics.tables WHERE name='text_keys');
SELECT pg_temp.check_count('SELECT count(DISTINCT word) n FROM text_keys',3,false);
ROLLBACK;
