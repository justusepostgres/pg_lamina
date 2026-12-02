\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.frequency_column = 'word';
SET LOCAL analytics.distinct_column = 'word';
SET LOCAL analytics.ordered_prefix_columns = '["t","word"]';
CREATE TABLE freq_source AS
SELECT timestamp '2024-01-01' + i*interval '1 second' AS t,
       CASE WHEN i%11=0 THEN NULL WHEN i%9=0 THEN '' ELSE (i%3)::text END AS word
FROM generate_series(1,190000) i;
SELECT analytics.convert_table('freq_source','freq_events');
CREATE FUNCTION pg_temp.check_freq(q text, use_summary boolean) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE baseline jsonb; result jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    baseline := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    result := analytics.profile_query(q);
    IF coalesce(result->'exact_top_count'->>'strategy'='frequency_summary',false) <> use_summary
       OR baseline->'rows' IS DISTINCT FROM result->'rows' THEN
        RAISE EXCEPTION 'unexpected frequency result: % %',q,result;
    END IF;
END;
$$;
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_events WHERE word<>'' GROUP BY word ORDER BY n DESC,word LIMIT 2$q$,true);
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_events WHERE word<>'1' GROUP BY word ORDER BY n DESC,word LIMIT 1$q$,true);
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_events WHERE word<>'' AND t<timestamp '2024-01-02' GROUP BY word ORDER BY n DESC,word LIMIT 1$q$,false);
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_events WHERE word<>'' GROUP BY word HAVING count(*)>999999 ORDER BY n DESC LIMIT 2$q$,false);
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_events WHERE word<>'' GROUP BY word ORDER BY n ASC,word LIMIT 2$q$,false);
SELECT pg_temp.check_freq($q$SELECT count(DISTINCT word) AS n FROM freq_events$q$,false);
SELECT pg_temp.check_freq($q$SELECT * FROM (SELECT word,count(*) AS n FROM freq_events WHERE word<>'' GROUP BY word ORDER BY n DESC,1,2 LIMIT 2) AS ranked(k,total)$q$,true);
CREATE TABLE freq_long AS SELECT timestamp '2024-01-01' t,
CASE WHEN i%2=0 THEN repeat('x',600) ELSE 'a' END AS word FROM generate_series(1,400) i;
SELECT analytics.convert_table('freq_long','freq_tied');
-- A residual group can tie the known group at the cutoff.
SELECT pg_temp.check_freq($q$SELECT word,count(*) AS n FROM freq_tied WHERE word<>'' GROUP BY word ORDER BY n DESC,word LIMIT 1$q$,false);
CREATE FUNCTION pg_temp.check_text_order(q text, expected boolean) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE baseline jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    baseline := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    actual := analytics.profile_query(q);
    IF coalesce(actual->'exact_top_count'->>'strategy'='ordered_text_summary',false) <> expected
       OR actual->'rows' IS DISTINCT FROM baseline->'rows' THEN
        RAISE EXCEPTION 'unexpected ordered text result for %: %',q,actual;
    END IF;
END;
$$;
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_events WHERE word<>'' ORDER BY word LIMIT 10$q$,true);
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_events WHERE word<>'1' ORDER BY word LIMIT 1$q$,false);
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_events WHERE word<>'' ORDER BY word DESC LIMIT 2$q$,false);
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_events WHERE word<>'' AND t<timestamp '2024-01-02' ORDER BY word LIMIT 2$q$,false);
SELECT pg_temp.check_text_order($q$SELECT * FROM (SELECT word FROM freq_events WHERE word<>'' ORDER BY word,1 LIMIT 10) AS result(c0)$q$,true);
SELECT pg_temp.check_text_order($q$SELECT upper(word) FROM (SELECT word FROM freq_events WHERE word<>'' ORDER BY word LIMIT 10) AS result$q$,false);
SELECT pg_temp.check_text_order($q$SELECT word FROM (SELECT word FROM freq_events WHERE word<>'' ORDER BY word LIMIT 10) AS result WHERE word<>'a'$q$,false);
CREATE TABLE freq_boundary(t timestamp,word text);
INSERT INTO freq_boundary VALUES ('2024-01-01',NULL),('2024-01-01',''),('2024-01-01','a'),
    ('2024-01-01',repeat('ą',300)),('2024-01-01',repeat('€',180));
SELECT analytics.convert_table('freq_boundary','freq_boundary');
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_boundary WHERE word<>'' ORDER BY word LIMIT 1$q$,true);
SELECT pg_temp.check_text_order($q$SELECT word FROM freq_boundary WHERE word<>'' ORDER BY word LIMIT 3$q$,false);
ROLLBACK;
