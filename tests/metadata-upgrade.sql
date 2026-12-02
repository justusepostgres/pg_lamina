\set ON_ERROR_STOP on

-- 1. Verify 0.2.0 -> 0.3.0 extension upgrade inside a transaction so existing
-- fixtures (events, sorted_events) and 0.3.0 extension state remain intact.
BEGIN;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.2.0';

DO $$ BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.2.0';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attname = 'source_schema' AND NOT attisdropped
    );
END $$;

CREATE TABLE legacy_source (id bigint, label text);
INSERT INTO legacy_source VALUES (1, 'alpha'), (2, 'beta'), (3, NULL);
SELECT lamina.convert_table('legacy_source', 'legacy_tbl');
DO $$ BEGIN
    ASSERT to_regclass('legacy_source') IS NULL;
END $$;

CREATE TABLE legacy_sorted_source (k integer, v text);
INSERT INTO legacy_sorted_source VALUES (20, 'z'), (10, 'a');
SELECT lamina.convert_table_sorted('legacy_sorted_source', 'legacy_sorted', ARRAY['k']);

CREATE TABLE legacy_drv_source (id integer, s text);
INSERT INTO legacy_drv_source VALUES (1, 'Tokyo'), (2, '東京');
SET LOCAL lamina.byte_length_columns = '{"s":"s_bytes"}';
SELECT lamina.convert_table('legacy_drv_source', 'drv_020');
RESET lamina.byte_length_columns;

CREATE TABLE legacy_rx_source (id integer, url text);
INSERT INTO legacy_rx_source VALUES (1, 'https://alpha.example/x');
SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SELECT lamina.convert_table('legacy_rx_source', 'rx_020');
RESET lamina.regexp_replace_columns;

ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';

DO $$
DECLARE
    fn_oid oid;
BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.3.0';
    fn_oid := to_regprocedure('lamina.append_table(regclass,text,text)');
    ASSERT fn_oid IS NOT NULL, 'missing lamina.append_table after 0.2.0->0.3.0 upgrade';
    ASSERT (SELECT pg_get_expr(proargdefaults, 0) FROM pg_catalog.pg_proc WHERE oid = fn_oid) = '''drop''::text';
    ASSERT NOT has_function_privilege('public', fn_oid, 'EXECUTE');

    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'legacy_tbl') = 3;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'legacy_sorted') = 2;
    ASSERT (SELECT sort_keys IS NULL AND source_schema IS NULL AND config IS NULL AND source_relid IS NULL AND delta_table IS NULL
            FROM lamina.tables WHERE name = 'legacy_tbl');
    ASSERT (SELECT sort_keys IS NULL AND source_schema IS NULL AND config IS NULL AND source_relid IS NULL AND delta_table IS NULL
            FROM lamina.tables WHERE name = 'legacy_sorted');
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM legacy_tbl') q) = '3';
    ASSERT (SELECT q->>'label' FROM lamina.query('SELECT label FROM legacy_tbl WHERE id = 2') q) = 'beta';
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT v FROM legacy_sorted ORDER BY k LIMIT 1') q) = 'a';
END $$;

-- Append into 0.2.0->0.3.0 upgraded tables (unsorted, sorted, byte_length_columns) and reject pre-0.3.0 regexp_replace_columns.
CREATE TABLE stg_legacy_tbl (id bigint, label text);
INSERT INTO stg_legacy_tbl VALUES (4, 'gamma');
SELECT lamina.append_table('stg_legacy_tbl', 'legacy_tbl');

CREATE TABLE stg_legacy_sorted (k integer, v text);
INSERT INTO stg_legacy_sorted VALUES (5, 'first'), (15, 'mid');
SELECT lamina.append_table('stg_legacy_sorted', 'legacy_sorted');

CREATE TABLE stg_drv_020 (id integer, s text);
INSERT INTO stg_drv_020 VALUES (3, 'λ');
SELECT lamina.append_table('stg_drv_020', 'drv_020');

CREATE TABLE stg_rx_020 (id integer, url text);
INSERT INTO stg_rx_020 VALUES (2, 'https://beta.example/y');

DO $$
DECLARE
    failed boolean := false;
    drv_rows jsonb;
BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'legacy_tbl') = 4;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM legacy_tbl') q) = '4';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'legacy_sorted') = 4;
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT v FROM legacy_sorted ORDER BY k LIMIT 1') q) = 'first';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'drv_020') = 3;
    SELECT jsonb_agg(q) INTO drv_rows FROM lamina.query('SELECT id, s, octet_length(s) AS ol FROM drv_020 ORDER BY id') q;
    ASSERT drv_rows = '[{"id":1,"s":"Tokyo","ol":5},{"id":2,"s":"東京","ol":6},{"id":3,"s":"λ","ol":2}]'::jsonb,
        format('unexpected drv_020 rows: %s', drv_rows);

    BEGIN
        PERFORM lamina.append_table('stg_rx_020', 'rx_020');
    EXCEPTION WHEN OTHERS THEN
        failed := true;
    END;
    ASSERT failed, 'expected pre-0.3.0 regexp_replace_columns append to be rejected';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'rx_020') = 1;
    ASSERT to_regclass('stg_rx_020') IS NOT NULL;
END $$;

-- Convert a richly configured sorted table on the upgraded 0.3.0 extension.
CREATE TABLE rich_source (
    id bigint,
    grp integer,
    ts timestamp,
    url varchar(128),
    code char(4),
    raw text
);
INSERT INTO rich_source VALUES
    (1, 10, '2026-01-01 00:00:00', 'https://alpha.example/x', 'AA  ', 'one'),
    (2, 10, '2026-01-02 00:00:00', 'https://beta.example/y', 'BB  ', 'two'),
    (3, 20, '2026-01-03 00:00:00', 'https://alpha.example/z', 'CC  ', 'three');

SET LOCAL lamina.storage_compression = 'lz4';
SET LOCAL lamina.row_group_rows = 8192;
SET LOCAL lamina.dictionary_limit_kb = 256;
SET LOCAL lamina.column_dictionary_limit_kb = '{"url":512}';
SET LOCAL lamina.column_compression = '{"raw":"zstd"}';
SET LOCAL lamina.integer_encodings = '{"id":"delta"}';
SET LOCAL lamina.bloom_columns = '["id","domain"]';
SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SET LOCAL lamina.byte_length_columns = '{"domain":"domain_bytes"}';
SET LOCAL lamina.distinct_column = 'domain';
SET LOCAL lamina.ordered_prefix_columns = '["ts","domain"]';
SET LOCAL lamina.frequency_column = 'domain';
SET LOCAL lamina.integer_frequency_columns = '["id","grp"]';
SET LOCAL lamina.grouped_byte_lengths = '["grp","domain"]';
SET LOCAL lamina.frequency_distinct_column = 'id';
SET LOCAL lamina.frequent_text_lengths = '["domain","raw"]';
SET LOCAL lamina.grouped_distinct_pairs = '["grp","id"]';

SELECT lamina.convert_table_sorted('rich_source', 'rich_tbl', ARRAY['domain', 'id']);

DO $$
DECLARE
    rec record;
    expected_schema jsonb;
BEGIN
    SELECT * INTO rec FROM lamina.tables WHERE name = 'rich_tbl';
    ASSERT rec.row_count = 3;
    ASSERT rec.sort_keys = ARRAY['domain', 'id'];
    ASSERT rec.source_relid = 'rich_source'::regclass;
    ASSERT rec.delta_table = format('lamina._delta_%s', rec.id);
    ASSERT to_regclass(rec.delta_table) IS NOT NULL;

    -- source_schema excludes derived columns (domain, domain_bytes) and preserves exact column order & type_oid.
    expected_schema := '[
        {"name":"id","type_oid":20,"arrow_type":"Int64"},
        {"name":"grp","type_oid":23,"arrow_type":"Int32"},
        {"name":"ts","type_oid":1114,"arrow_type":"TimestampMicrosecond"},
        {"name":"url","type_oid":1043,"arrow_type":"Utf8"},
        {"name":"code","type_oid":1042,"arrow_type":"Utf8"},
        {"name":"raw","type_oid":25,"arrow_type":"Utf8"}
    ]'::jsonb;
    ASSERT rec.source_schema = expected_schema, format('unexpected source_schema: %s', rec.source_schema);

    ASSERT (rec.config->>'version')::int = 1;
    ASSERT rec.config->>'storage_compression' = 'lz4';
    ASSERT (rec.config->>'row_group_rows')::int = 8192;
    ASSERT (rec.config->>'dictionary_limit_kb')::int = 256;
    ASSERT rec.config->'column_dictionary_limit_kb' = '{"url":512}'::jsonb;
    ASSERT rec.config->'column_compression' = '{"raw":"zstd"}'::jsonb;
    ASSERT rec.config->'integer_encodings' = '{"id":"delta"}'::jsonb;
    ASSERT rec.config->'bloom_columns' = '["domain","id"]'::jsonb;
    ASSERT rec.config->'regexp_replace_columns' = '{"domain":["url","^https?://([^/]+)/.*$","\\1"]}'::jsonb;
    ASSERT rec.config->'byte_length_columns' = '{"domain":"domain_bytes"}'::jsonb;
    ASSERT rec.config->>'distinct_column' = 'domain';
    ASSERT rec.config->'ordered_prefix_columns' = '["ts","domain"]'::jsonb;
    ASSERT rec.config->>'frequency_column' = 'domain';
    ASSERT rec.config->'integer_frequency_columns' = '["id","grp"]'::jsonb;
    ASSERT rec.config->'grouped_byte_lengths' = '["grp","domain"]'::jsonb;
    ASSERT rec.config->>'frequency_distinct_column' = 'id';
    ASSERT rec.config->'frequent_text_lengths' = '["domain","raw"]'::jsonb;
    ASSERT rec.config->'grouped_distinct_pairs' = '["grp","id"]'::jsonb;

    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(DISTINCT domain) AS n FROM rich_tbl') q) = '2';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT sum(domain_bytes) AS n FROM rich_tbl') q) = '38';
END $$;
ROLLBACK;

-- 2. Verify fresh 0.3.0 unsorted conversion and pg_extension_config_dump registration.
BEGIN;
CREATE TABLE fresh_unsorted_source (
    b boolean,
    s smallint,
    d date,
    f double precision,
    t text
);
INSERT INTO fresh_unsorted_source VALUES (true, 7, '2026-02-01', 3.5, 'hello');
SELECT lamina.convert_table('fresh_unsorted_source', 'fresh_unsorted');

DO $$
DECLARE
    rec record;
    ext_cfg regclass[];
BEGIN
    SELECT * INTO rec FROM lamina.tables WHERE name = 'fresh_unsorted';
    ASSERT rec.row_count = 1;
    ASSERT rec.sort_keys = '{}'::text[];
    ASSERT rec.sort_keys IS NOT NULL;
    ASSERT rec.source_relid = 'fresh_unsorted_source'::regclass;
    ASSERT rec.delta_table = format('lamina._delta_%s', rec.id);
    ASSERT to_regclass(rec.delta_table) IS NOT NULL;
    ASSERT rec.source_schema = '[
        {"name":"b","type_oid":16,"arrow_type":"Boolean"},
        {"name":"s","type_oid":21,"arrow_type":"Int16"},
        {"name":"d","type_oid":1082,"arrow_type":"Date32"},
        {"name":"f","type_oid":701,"arrow_type":"Float64"},
        {"name":"t","type_oid":25,"arrow_type":"Utf8"}
    ]'::jsonb, format('unexpected fresh source_schema: %s', rec.source_schema);
    ASSERT rec.config->>'storage_compression' = 'zstd';
    ASSERT (rec.config->>'row_group_rows')::int = 131072;
    ASSERT (rec.config->>'dictionary_limit_kb')::int = 1024;
    ASSERT rec.config->'regexp_replace_columns' = '{}'::jsonb;
    ASSERT rec.config->'byte_length_columns' = '{}'::jsonb;

    SELECT extconfig INTO ext_cfg FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina';
    ASSERT 'lamina.tables'::regclass = ANY(ext_cfg);
    ASSERT 'lamina.segments'::regclass = ANY(ext_cfg);
END $$;
ROLLBACK;

SELECT 'metadata upgrade tests passed' AS result;
