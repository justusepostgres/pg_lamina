\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
SET LOCAL analytics.frequency_column = 'word';
CREATE TABLE text_distinct_input AS
SELECT CASE WHEN i%17=0 THEN NULL WHEN i%11=0 THEN ''
            WHEN i<9000 THEN 'hot''' || (i%3) ELSE 'tail' || (i%150) END word,
       CASE WHEN i%7=0 THEN NULL ELSE i%1200 END::bigint AS visitor
FROM generate_series(1,12000) i;
SELECT analytics.convert_table('text_distinct_input','text_distinct_hits');
CREATE FUNCTION pg_temp.check_distinct(q text, expected boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE direct jsonb; bounded jsonb;
BEGIN
    SET LOCAL analytics.frequency_summary=off;
    direct := analytics.profile_query(q);
    SET LOCAL analytics.frequency_summary=on;
    bounded := analytics.profile_query(q);
    IF bounded->'rows' IS DISTINCT FROM direct->'rows' OR
        coalesce(bounded->'exact_top_count'->>'strategy'='text_frequency_distinct',false) <> expected THEN
        RAISE EXCEPTION 'wrong result or execution path for %: %',q,bounded;
    END IF;
END $$;
SELECT pg_temp.check_distinct($q$SELECT * FROM (
    SELECT word,count(DISTINCT visitor) n FROM text_distinct_hits WHERE word<>''
    GROUP BY word ORDER BY n DESC,word LIMIT 3) AS answer(label,visitors)$q$,true);
SELECT pg_temp.check_distinct($q$SELECT word,count(DISTINCT visitor) n FROM text_distinct_hits
    WHERE word<>'' AND visitor>1000 GROUP BY word ORDER BY n DESC,word LIMIT 3$q$,false);
-- The most frequent 32 groups have one visitor each. Three less frequent
-- groups have ten distinct visitors and so must win.
CREATE TABLE missed_source AS
SELECT 'many' || g AS word, 1::bigint AS visitor FROM generate_series(1,32) g, generate_series(1,100) r
UNION ALL
SELECT 'few' || g, r::bigint FROM generate_series(1,3) g, generate_series(1,10) r;
SELECT analytics.convert_table('missed_source','missed_hits');
SELECT pg_temp.check_distinct($q$SELECT word,count(DISTINCT visitor) n FROM missed_hits
    WHERE word<>'' GROUP BY word ORDER BY n DESC,word LIMIT 3$q$,false);
ROLLBACK;
