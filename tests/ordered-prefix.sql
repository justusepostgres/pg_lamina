\set ON_ERROR_STOP on
-- Exercise automatic admission, an uncertified cutoff, and ordinary scans.
BEGIN;
SET LOCAL analytics.ordered_prefix_columns = '["t","word"]';
SET LOCAL analytics.distinct_column = 'word';
CREATE TABLE prefix_regression_heap AS
SELECT timestamp '2024-01-01' + (i % 2000) * interval '1 second' AS t,
       CASE WHEN i % 5 = 0 THEN '' ELSE lpad((i % 71)::text, 2, '0') END AS word,
       i AS sequence
FROM generate_series(1,160000) AS i;
SELECT analytics.convert_table('prefix_regression_heap','prefix_regression');
CREATE FUNCTION pg_temp.prefix_check(statement text, expected boolean) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE a jsonb; b jsonb;
BEGIN
    PERFORM set_config('analytics.ordered_prefix','off',true);
    a := analytics.profile_query(statement);
    PERFORM set_config('analytics.ordered_prefix','on',true);
    b := analytics.profile_query(statement);
    IF (b->'cache_usage'->>'ordered_prefix')::boolean IS DISTINCT FROM expected
       OR a->'rows' IS DISTINCT FROM b->'rows' THEN
        RAISE EXCEPTION 'unexpected ordered prefix result for %, expected %, got %', statement, expected, b;
    END IF;
END;
$$;
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_regression WHERE word <> '99' ORDER BY t, word LIMIT 10$q$,true);
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_regression WHERE word <> '' ORDER BY t, word LIMIT 10$q$,false);
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_regression WHERE word <> '99' ORDER BY t DESC, word LIMIT 10$q$,false);
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_regression WHERE word <> '99' AND sequence < 20 ORDER BY t, word LIMIT 10$q$,false);
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_regression WHERE word <> '99' ORDER BY t, word LIMIT 10 OFFSET 1$q$,false);
SELECT pg_temp.prefix_check($q$SELECT COUNT(DISTINCT word) AS n FROM prefix_regression$q$,false);
SELECT pg_temp.prefix_check($q$SELECT word AS label FROM prefix_regression WHERE word <> '99' ORDER BY t, label LIMIT 10$q$,true);
SELECT pg_temp.prefix_check($q$SELECT word AS label FROM prefix_regression ORDER BY t, label LIMIT 10$q$,true);
SELECT pg_temp.prefix_check($q$SELECT upper(word) AS label FROM prefix_regression ORDER BY t, label LIMIT 10$q$,false);
SELECT pg_temp.prefix_check($q$SELECT * FROM (SELECT word FROM prefix_regression WHERE word <> '99' ORDER BY t, 1 LIMIT 10) AS result(c0)$q$,true);
SELECT pg_temp.prefix_check($q$SELECT * FROM (SELECT word FROM prefix_regression WHERE word <> '99' ORDER BY t, word, 1 LIMIT 10) AS result(c0)$q$,true);
SELECT pg_temp.prefix_check($q$SELECT * FROM (SELECT upper(word) FROM prefix_regression ORDER BY t, 1 LIMIT 10) AS result(c0)$q$,false);
CREATE TABLE prefix_null_heap(t timestamp, word text);
INSERT INTO prefix_null_heap VALUES (NULL,'a'), ('2024-01-01','b');
SELECT analytics.convert_table('prefix_null_heap','prefix_null');
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_null WHERE word <> '' ORDER BY t, word LIMIT 10$q$,false);
CREATE TABLE prefix_empty_heap(t timestamp, word text);
SELECT analytics.convert_table('prefix_empty_heap','prefix_empty');
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_empty WHERE word <> '' ORDER BY t, word LIMIT 10$q$,true);
CREATE TABLE prefix_wide_heap(t timestamp, word text);
INSERT INTO prefix_wide_heap VALUES ('2024-01-01',repeat('a',3000)),('2024-01-02','b');
SELECT analytics.convert_table('prefix_wide_heap','prefix_wide');
SELECT pg_temp.prefix_check($q$SELECT word FROM prefix_wide WHERE word <> '' ORDER BY t, word LIMIT 1$q$,false);
-- Keep the fixture small while exercising a catalog beyond the 1,024-segment cutoff.
CREATE TABLE large_prefix_heap(t timestamp, word text);
INSERT INTO large_prefix_heap VALUES ('2024-01-01','a'),('2024-01-01','b'),('2024-01-02','c');
SELECT analytics.convert_table('large_prefix_heap','large_prefix');
INSERT INTO analytics.segments(table_id,ordinal,data)
SELECT s.table_id, g.ordinal, s.data
FROM analytics.segments s JOIN analytics.tables t ON t.id=s.table_id
CROSS JOIN generate_series(1,1024) g(ordinal)
WHERE t.name='large_prefix' AND s.ordinal=0;
UPDATE analytics.tables SET row_count=3075 WHERE name='large_prefix';
SELECT pg_temp.prefix_check($q$SELECT word FROM large_prefix WHERE word <> 'a' ORDER BY t,word LIMIT 2$q$,true);
SELECT pg_temp.prefix_check($q$SELECT word FROM large_prefix WHERE word <> 'a' ORDER BY t,word LIMIT 100$q$,true);
SELECT pg_temp.prefix_check($q$SELECT word FROM large_prefix WHERE word <> 'b' ORDER BY t,word LIMIT 1$q$,true);
SELECT pg_temp.prefix_check($q$SELECT word FROM large_prefix ORDER BY t,word LIMIT 3$q$,true);
-- An incomplete earlier segment can hide a qualifying row behind the excluded values.
CREATE TABLE hidden_prefix_heap AS SELECT timestamp '2001-01-01' AS t,
    CASE WHEN i<=32 THEN '' ELSE 'hidden' END AS word FROM generate_series(1,33) i;
SELECT analytics.convert_table('hidden_prefix_heap','hidden_prefix');
INSERT INTO analytics.segments(table_id,ordinal,data)
SELECT d.id,1025,s.data FROM analytics.tables d CROSS JOIN analytics.segments s
JOIN analytics.tables h ON h.id=s.table_id
WHERE d.name='large_prefix' AND h.name='hidden_prefix';
UPDATE analytics.tables SET row_count=row_count+33 WHERE name='large_prefix';
SELECT pg_temp.prefix_check($q$SELECT word FROM large_prefix WHERE word <> '' ORDER BY t,word LIMIT 2$q$,false);
ROLLBACK;
