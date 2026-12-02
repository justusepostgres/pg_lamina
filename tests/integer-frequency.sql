\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.integer_frequency_column='u';
CREATE TABLE int_freq_input(u bigint);
INSERT INTO int_freq_input SELECT CASE WHEN i%11=0 THEN NULL WHEN i%7=0 THEN -9223372036854775807 ELSE (i%4)::bigint END FROM generate_series(1,262144) i;
SELECT analytics.convert_table('int_freq_input','ifreq');
CREATE FUNCTION pg_temp.check_frequency(q text, expected boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE baseline jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    baseline := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    actual := analytics.profile_query(q);
    IF actual->'rows' IS DISTINCT FROM baseline->'rows'
       OR COALESCE(actual#>>'{exact_top_count,strategy}'='integer_frequency_summary',false) IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'unexpected integer frequency result for %: % versus %',q,baseline,actual;
    END IF;
END;
$$;
SELECT pg_temp.check_frequency('SELECT u AS k,count(*) AS n FROM ifreq GROUP BY u ORDER BY n DESC LIMIT 1',true);
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq WHERE u<0 GROUP BY u ORDER BY n DESC LIMIT 1',false);
SELECT pg_temp.check_frequency('SELECT u,count(u) AS n FROM ifreq GROUP BY u ORDER BY n DESC LIMIT 1',false);
CREATE FUNCTION pg_temp.check_filtered(q text, expected boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE baseline jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    baseline := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    actual := analytics.profile_query(q);
    IF actual->'rows' IS DISTINCT FROM baseline->'rows'
       OR COALESCE(actual#>>'{exact_top_count,strategy}'='integer_frequency_filtered_count',false) IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'unexpected filtered count for %: % versus %',q,baseline,actual;
    END IF;
END;
$$;
SELECT pg_temp.check_filtered('SELECT count(*) AS n FROM ifreq WHERE u<>0',true);
SELECT pg_temp.check_filtered('SELECT * FROM (SELECT count(*) FROM ifreq WHERE u=1) AS s(matches)',true);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq WHERE u=1000',true);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq WHERE u>0 AND u<3',false);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq WHERE u=1 LIMIT 1 OFFSET 1',false);
SELECT pg_temp.check_filtered('SELECT count(u) FROM ifreq WHERE u=1',false);
SELECT pg_temp.check_filtered('SELECT count(*)+1 FROM ifreq WHERE u=1',false);
CREATE FUNCTION pg_temp.check_scalar_count(q text, strategy text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE control jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    control:=analytics.profile_query(q)->'rows';
    PERFORM set_config('analytics.frequency_summary','on',true);
    actual:=analytics.profile_query(q);
    ASSERT actual->'rows'=control,actual::text;
    ASSERT (actual#>>'{exact_top_count,strategy}') IS NOT DISTINCT FROM strategy,actual::text;
END $$;
SELECT pg_temp.check_scalar_count('SELECT COUNT(*) AS n FROM ifreq','integer_frequency_row_count');
SELECT pg_temp.check_scalar_count('SELECT COUNT(u) AS n FROM ifreq','integer_frequency_non_null_count');
SELECT pg_temp.check_scalar_count('SELECT * FROM (SELECT COUNT(*) FROM ifreq) s("Row count")','integer_frequency_row_count');
SELECT pg_temp.check_scalar_count('SELECT count(NULL) AS n FROM ifreq',NULL);
SELECT pg_temp.check_scalar_count('SELECT count(*) AS n FROM ifreq LIMIT 1 OFFSET 1',NULL);
SAVEPOINT no_total;
-- Remove the optional non-null total from the last v1 integer marker.
-- Offsets include the column name and number of retained integer keys.
UPDATE analytics.segments SET data=set_byte(data,4+40+1+1+8+8+1+get_byte(data,4+40+1+1+8+8)*16,0)
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='ifreq') AND ordinal=1;
SELECT pg_temp.check_scalar_count('SELECT COUNT(*) FROM ifreq',NULL);
ROLLBACK TO no_total;
CREATE TABLE count_empty(u bigint);
SELECT analytics.convert_table('count_empty','count_empty');
SELECT pg_temp.check_scalar_count('SELECT count(*) FROM count_empty','integer_frequency_row_count');
SELECT pg_temp.check_scalar_count('SELECT count(u) FROM count_empty','integer_frequency_non_null_count');
CREATE TABLE all_null_input AS SELECT NULL::bigint u FROM generate_series(1,17);
SELECT analytics.convert_table('all_null_input','all_null_counts');
SELECT pg_temp.check_scalar_count('SELECT count(*) FROM all_null_counts','integer_frequency_row_count');
SELECT pg_temp.check_scalar_count('SELECT count(u) FROM all_null_counts','integer_frequency_non_null_count');
SAVEPOINT removed;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='ifreq') AND ordinal=0;
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq GROUP BY u ORDER BY n DESC LIMIT 1',false);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq WHERE u<>0',false);
SELECT pg_temp.check_scalar_count('SELECT COUNT(*) FROM ifreq',NULL);
ROLLBACK TO removed;
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq GROUP BY u ORDER BY n DESC LIMIT 1',true);
CREATE TABLE int_freq_other(u bigint);
INSERT INTO int_freq_other SELECT 42 FROM generate_series(1,262144);
SELECT analytics.convert_table('int_freq_other','ifreq_other');
SAVEPOINT mixed;
UPDATE analytics.segments t SET data=s.data FROM analytics.segments s
WHERE t.table_id=(SELECT id FROM analytics.tables WHERE name='ifreq') AND s.table_id=(SELECT id FROM analytics.tables WHERE name='ifreq_other') AND t.ordinal=0 AND s.ordinal=t.ordinal;
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq GROUP BY u ORDER BY n DESC LIMIT 1',false);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq WHERE u<>0',false);
ROLLBACK TO mixed;
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq_other GROUP BY u ORDER BY n DESC,u LIMIT 1',true);
CREATE TABLE int_freq_ties AS SELECT i::bigint AS u FROM generate_series(1,2048) i;
SELECT analytics.convert_table('int_freq_ties','ifreq_ties');
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq_ties GROUP BY u ORDER BY n DESC,u LIMIT 10',false);
SELECT pg_temp.check_filtered('SELECT count(*) FROM ifreq_ties WHERE u=9999',false);
-- A complete signed integer histogram can answer the entire grouped count.
-- Exercise nullable groups, predicates, projections, and an incomplete proof.
CREATE TABLE grouped_input AS SELECT CASE WHEN i%11=0 THEN NULL ELSE (i%9-4)::smallint END AS k
 FROM generate_series(1,262144) i;
SET LOCAL analytics.integer_frequency_column='k';
SELECT analytics.convert_table('grouped_input','grouped_freq');
SET LOCAL analytics.encoded_counts=on;
CREATE FUNCTION pg_temp.check_grouped(q text, expected boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE ordinary jsonb; candidate jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    ordinary := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    candidate := analytics.profile_query(q);
    IF ordinary->'rows' IS DISTINCT FROM candidate->'rows'
       OR COALESCE(candidate#>>'{encoded_counts,strategy}'='complete_integer_frequencies',false) IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'unexpected grouped count for %: % versus %',q,ordinary,candidate;
    END IF;
END;
$$;
SELECT pg_temp.check_grouped('SELECT k,count(*) AS n FROM grouped_freq WHERE k<>0 GROUP BY k ORDER BY n DESC,k',true);
SELECT pg_temp.check_grouped('SELECT k,count(*) AS n FROM grouped_freq GROUP BY k ORDER BY k NULLS LAST',true);
SELECT pg_temp.check_grouped('SELECT k,count(*) AS n FROM grouped_freq WHERE k>100 GROUP BY k ORDER BY k',true);
SELECT pg_temp.check_grouped('SELECT k,count(k) AS n FROM grouped_freq GROUP BY k ORDER BY k',false);
SAVEPOINT missing_group;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='grouped_freq') AND ordinal=0;
SELECT pg_temp.check_grouped('SELECT k,count(*) AS n FROM grouped_freq GROUP BY k ORDER BY k',false);
ROLLBACK TO missing_group;
CREATE TABLE incomplete_input AS SELECT (i%400)::smallint AS k FROM generate_series(1,65536) i;
SELECT analytics.convert_table('incomplete_input','incomplete_freq');
SELECT pg_temp.check_grouped('SELECT k,count(*) AS n FROM incomplete_freq WHERE k<>0 GROUP BY k ORDER BY n DESC,k',false);

SET LOCAL analytics.integer_frequency_column='u';
CREATE TABLE int_freq_empty(u bigint);
SELECT analytics.convert_table('int_freq_empty','ifreq_empty');
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq_empty GROUP BY u ORDER BY n DESC,u LIMIT 1',false);
-- Q36 groups by a signed source column and arithmetic projections of it.
-- The subtraction is evaluated as Int64, including for the smallest Int32.
CREATE TABLE int_freq_ip AS SELECT CASE WHEN i%4=0 THEN -2147483648
 WHEN i%3=0 THEN 2147483647 ELSE (i%11)::bigint END::integer AS u
 FROM generate_series(1,131073) i;
SELECT analytics.convert_table('int_freq_ip','ifreq_ip');
SELECT pg_temp.check_frequency('SELECT u,u-1 AS a,u-2 AS b,u-3 AS d,count(*) AS c FROM ifreq_ip GROUP BY u,u-1,u-2,u-3 ORDER BY c DESC,u,a,b,d LIMIT 10',true);
SELECT pg_temp.check_frequency('SELECT u,u*2 AS doubled,count(*) AS c FROM ifreq_ip GROUP BY u,u*2 ORDER BY c DESC,u LIMIT 10',false);
CREATE TABLE int_freq_small AS SELECT CASE WHEN i%2=0 THEN -32768 ELSE 32767 END::smallint AS u FROM generate_series(1,65536) i;
SELECT analytics.convert_table('int_freq_small','ifreq_small');
SELECT pg_temp.check_filtered('SELECT count(*) AS n FROM ifreq_small WHERE u<>32767',true);
SELECT pg_temp.check_frequency('SELECT u,count(*) AS n FROM ifreq_small GROUP BY u ORDER BY n DESC,u LIMIT 2',true);
SET LOCAL analytics.frequency_column='word';
SET LOCAL analytics.distinct_column='word';
CREATE TABLE int_freq_both AS SELECT (i%2)::bigint AS u, (i%3)::text AS word FROM generate_series(1,131075) i;
SELECT analytics.convert_table('int_freq_both','ifreq_both');
SELECT pg_temp.check_frequency('SELECT u AS key,count(*) AS n FROM ifreq_both GROUP BY u ORDER BY n DESC,key LIMIT 1',true);
DO $$
BEGIN
    IF analytics.profile_query($q$SELECT word,count(*) AS n FROM ifreq_both WHERE word<>'' GROUP BY word ORDER BY n DESC,word LIMIT 1$q$)#>>'{exact_top_count,strategy}' IS DISTINCT FROM 'frequency_summary' THEN
        RAISE EXCEPTION 'text frequency index unavailable beside integer summary';
    END IF;
END;
$$;
-- Both indexed columns must survive the same conversion and alternate in cache.
SET LOCAL analytics.integer_frequency_column='';
SET LOCAL analytics.integer_frequency_columns='["a","b"]';
CREATE TABLE multi_int_input AS SELECT (i%3)::int AS a, (i%5-3)::smallint AS b,
  (i%6)::text AS word FROM generate_series(1,262145) i;
SELECT analytics.convert_table('multi_int_input','multi_int');
DO $$
DECLARE column_name text; q text; actual jsonb; visited text[]:=ARRAY[]::text[];
BEGIN
    FOREACH column_name IN ARRAY ARRAY['a','b','a','b'] LOOP
        q:=format('SELECT %I AS k,count(*) AS n FROM multi_int GROUP BY %I ORDER BY n DESC,k LIMIT 2',column_name,column_name);
        actual:=analytics.profile_query(q);
        ASSERT (actual#>>'{exact_top_count,summary_cache_hit}')::boolean = (column_name=ANY(visited));
        visited:=array_append(visited,column_name);
        PERFORM pg_temp.check_frequency(q,true);
    END LOOP;
END;
$$;
SET LOCAL analytics.frequency_column='';
SET LOCAL analytics.distinct_column='';
-- An empty candidate sample for one column must preserve its sibling's keys.
SET LOCAL analytics.integer_frequency_columns='["a","key.with.dot"]';
CREATE TABLE sample_null_column AS SELECT NULL::integer AS a,
    (i%3)::smallint AS "key.with.dot" FROM generate_series(1,4096) i;
SELECT analytics.convert_table('sample_null_column','sample_nulls');
SELECT pg_temp.check_frequency('SELECT a,count(*) AS n FROM sample_nulls GROUP BY a ORDER BY n DESC LIMIT 1',true);
SELECT pg_temp.check_frequency('SELECT "key.with.dot" AS k,count(*) AS n FROM sample_nulls GROUP BY "key.with.dot" ORDER BY n DESC,k LIMIT 1',true);
SELECT pg_temp.check_frequency('SELECT * FROM (SELECT a,count(*) AS n FROM multi_int GROUP BY a ORDER BY n DESC,1,2 LIMIT 2) AS result(c0,c1)',true);
SELECT pg_temp.check_frequency('SELECT c1 AS total,c0 AS bucket FROM (SELECT a,count(*) AS n FROM multi_int GROUP BY a ORDER BY n DESC,1,2 LIMIT 2) AS result(c0,c1)',true);
SELECT pg_temp.check_frequency('SELECT * FROM (SELECT a,count(*) AS n FROM multi_int GROUP BY a ORDER BY n DESC,a DESC LIMIT 2) AS result(c0,c1)',false);
SELECT pg_temp.check_frequency('SELECT * FROM (SELECT a,count(*) AS n FROM multi_int GROUP BY a ORDER BY n DESC,a LIMIT 2) AS result(c0,c1) WHERE c1>1',false);
-- An exact summary must short-circuit speculative encoded group reads.
SET LOCAL analytics.encoded_counts=on;
DO $$
DECLARE q text:='SELECT * FROM (SELECT a,a-1 AS b,count(*) AS n FROM multi_int GROUP BY a,a-1 ORDER BY n DESC,a,b,n LIMIT 2) AS ranked(k,offset_key,total)'; p jsonb;
BEGIN
    PERFORM pg_temp.check_frequency(q,true);
    p:=analytics.profile_query(q);
    ASSERT p#>>'{encoded_counts,reason}'='frequency summary answered query';
    ASSERT (p->>'read_bytes')::bigint=0;
END;
$$;
CREATE TABLE invalid_multi(a int, t text);
DO $$
DECLARE setting text; failed boolean;
BEGIN
    FOREACH setting IN ARRAY ARRAY['["a","a"]','["a","t"]','["missing"]','not JSON'] LOOP
        PERFORM set_config('analytics.integer_frequency_columns',setting,true);
        failed:=false;
        BEGIN
            PERFORM analytics.convert_table('invalid_multi','invalid_summary');
        EXCEPTION WHEN OTHERS THEN
            failed:=true;
        END;
        ASSERT failed AND to_regclass('invalid_multi') IS NOT NULL;
        ASSERT NOT EXISTS (SELECT FROM analytics.tables WHERE name='invalid_summary');
    END LOOP;
END;
$$;
ROLLBACK;
