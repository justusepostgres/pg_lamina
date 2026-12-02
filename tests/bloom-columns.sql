\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_lamina';
CREATE TABLE bloom_heap(i bigint, "text.key" text);
INSERT INTO bloom_heap
SELECT i, CASE WHEN i % 3 <> 0 THEN '値' || i END FROM generate_series(1,131073) AS i;
SET LOCAL lamina.bloom_columns='["i","text.key"]';
SELECT lamina.convert_table_sorted('bloom_heap','bloom_lookup',ARRAY['i']);
DO $$
BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query(
        'SELECT count(*) AS n FROM bloom_lookup WHERE i IN (-1,131072,131073)'
    ) q) = '2';
    ASSERT (SELECT q->>'v' FROM lamina.query(
        $q$SELECT i AS v FROM bloom_lookup WHERE "text.key"='値131072'$q$
    ) q) = '131072';
    ASSERT (SELECT q->>'n' FROM lamina.query(
        'SELECT count(*) AS n FROM bloom_lookup WHERE "text.key" IS NULL'
    ) q) = '43691';
END $$;
CREATE TABLE empty_bloom(i bigint);
DO $$
DECLARE setting text;
BEGIN
    FOREACH setting IN ARRAY ARRAY['null','{}','["missing"]','[7]'] LOOP
        PERFORM set_config('lamina.bloom_columns',setting,true);
        BEGIN
            PERFORM lamina.convert_table('empty_bloom','invalid_bloom');
        EXCEPTION WHEN OTHERS THEN
            ASSERT to_regclass('empty_bloom') IS NOT NULL;
            ASSERT NOT EXISTS (SELECT FROM lamina.tables WHERE name='invalid_bloom');
            CONTINUE;
        END;
        RAISE EXCEPTION 'accepted invalid bloom_columns setting %', setting;
    END LOOP;
END $$;
RESET lamina.bloom_columns;
SELECT lamina.convert_table('empty_bloom','default_bloom');
ROLLBACK;
