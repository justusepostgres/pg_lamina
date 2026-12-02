\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.dictionary_limit_kb=64;
CREATE TEMP TABLE dict_fixture AS
SELECT md5((i%4096)::text) AS "a.b", md5((i%4096)::text) AS b
FROM generate_series(1,65536) AS i;
CREATE TABLE dict_input AS TABLE dict_fixture;
SELECT analytics.convert_table('dict_input','dict_low');
CREATE TABLE dict_input AS TABLE dict_fixture;
SET LOCAL analytics.column_dictionary_limit_kb='{"a.b":16384}';
SELECT analytics.convert_table('dict_input','dict_mixed');
CREATE TABLE dict_input AS TABLE dict_fixture;
RESET analytics.column_dictionary_limit_kb;
SET LOCAL analytics.dictionary_limit_kb=16384;
SELECT analytics.convert_table('dict_input','dict_high');

DO $$
DECLARE sizes bigint[];
BEGIN
    SELECT array_agg(octet_length(s.data)::bigint ORDER BY t.id) INTO sizes
    FROM analytics.segments s JOIN analytics.tables t ON t.id=s.table_id
    WHERE t.name IN ('dict_low','dict_mixed','dict_high');
    ASSERT cardinality(sizes)=3;
    ASSERT sizes[1]>sizes[2] AND sizes[2]>sizes[3],sizes::text;
    ASSERT (SELECT q->>'n' FROM analytics.query(
        'SELECT count(*) AS n FROM dict_mixed WHERE "a.b"=b') q)='65536';
END $$;
CREATE TABLE dict_input(t text);
DO $$
DECLARE setting text; rejected boolean;
BEGIN
    FOREACH setting IN ARRAY ARRAY['[]','null','{"missing":64}','{"t":0}',
        '{"t":16385}','{"t":64.5}','{"t":"512"}'] LOOP
        PERFORM set_config('analytics.column_dictionary_limit_kb',setting,true);
        rejected:=false;
        BEGIN
            PERFORM analytics.convert_table('dict_input','invalid_dictionary');
        EXCEPTION WHEN OTHERS THEN rejected:=true;
        END;
        ASSERT rejected,setting;
        ASSERT to_regclass('dict_input') IS NOT NULL;
        ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='invalid_dictionary');
    END LOOP;
END $$;
ROLLBACK;
