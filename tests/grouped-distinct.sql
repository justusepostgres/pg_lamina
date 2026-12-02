\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE group_set_input(r integer,u bigint);
INSERT INTO group_set_input VALUES (NULL,NULL),(NULL,5),(NULL,5),(1,NULL),(2,-5),(2,0),
    (255,NULL),(256,NULL),(-1,5),(-1,5),(2147483647,0),(2,-5),(2,9223372036854775807),(2,-9223372036854775808);
SELECT analytics.convert_table('group_set_input','group_sets');
CREATE FUNCTION pg_temp.check_groups(q text, eligible boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE before jsonb; after jsonb;
BEGIN
    PERFORM set_config('analytics.grouped_distinct_lists','off',true);
    before := analytics.profile_query(q);
    PERFORM set_config('analytics.grouped_distinct_lists','on',true);
    after := analytics.profile_query(q);
    IF before->'rows' IS DISTINCT FROM after->'rows'
       OR (after->'cache_usage' ? 'grouped_distinct_lists') IS DISTINCT FROM eligible THEN
        RAISE EXCEPTION 'grouped distinct mismatch for %: % versus %',q,before,after;
    END IF;
END;
$$;
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) AS n FROM group_sets GROUP BY r ORDER BY n DESC,r',true);
DO $$
DECLARE profile jsonb; timings jsonb;
BEGIN
    profile := analytics.profile_query('SELECT r,count(DISTINCT u) AS n FROM group_sets GROUP BY r');
    timings := profile#>'{cache_usage,grouped_distinct_lists,timings_ms}';
    ASSERT timings IS NOT NULL AND timings ?& ARRAY['scan_stream','append_lists','sort_and_deduplicate'];
    ASSERT NOT EXISTS (SELECT 1 FROM jsonb_each_text(timings) WHERE value::float8 < 0);
    ASSERT (SELECT sum(value::float8) FROM jsonb_each_text(timings)) <= (profile->>'elapsed_ms')::float8;
END $$;
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) AS n FROM group_sets GROUP BY r ORDER BY n DESC,r LIMIT 2',true);
SELECT pg_temp.check_groups('SELECT r,count(u) AS n FROM group_sets GROUP BY r ORDER BY r',false);
SELECT pg_temp.check_groups('SELECT count(DISTINCT u) AS n FROM group_sets',false);
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) AS n FROM group_sets WHERE r IS NOT NULL GROUP BY r ORDER BY r',false);
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u),count(*) FROM group_sets GROUP BY r ORDER BY r',false);
CREATE TABLE group_set_empty(r integer,u bigint);
SELECT analytics.convert_table('group_set_empty','group_empty');
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) AS n FROM group_empty GROUP BY r',true);
-- Revisit direct and overflow keys across batches, including NULL-only groups.
CREATE TABLE group_directory_input AS
SELECT (ARRAY[255,256,16383,16384,-1,NULL])[1+i%6] AS r,
       CASE WHEN i%6<>5 AND i%7<>0 THEN (i%5003)::bigint END AS u
FROM generate_series(0,149999) i;
SELECT analytics.convert_table('group_directory_input','group_directory');
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) n FROM group_directory GROUP BY r ORDER BY r NULLS FIRST',true);
-- One large group, many small ones, and an all-NULL value group exercise worker partitioning.
CREATE TABLE group_worker_input AS
SELECT CASE WHEN i%11=0 THEN NULL WHEN i%3=0 THEN i%257 ELSE 1 END::integer r,
       CASE WHEN i%257<>0 THEN (i%70001)::bigint END u
FROM generate_series(1,180000) i;
SELECT analytics.convert_table('group_worker_input','group_worker_sets');
SET LOCAL analytics.query_workers=4;
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u) n FROM group_worker_sets GROUP BY r ORDER BY r NULLS FIRST',true);
-- Long runs cross scan batches. The sums vary within each run and include negative values.
CREATE TABLE mixed_run_input AS
SELECT CASE WHEN i<9000 THEN -1 ELSE (i/377)%8 END::int r,
       (i/41)::bigint u, ((i%211)-105)::smallint a, ((i%57)-28)::smallint w
FROM generate_series(0,150000) i;
SELECT analytics.convert_table('mixed_run_input','mixed_runs');
SELECT pg_temp.check_groups('SELECT r,sum(a),count(*),avg(w),count(DISTINCT u) FROM mixed_runs GROUP BY r ORDER BY r',true);
CREATE TABLE mixed_input(r integer,u bigint,a smallint,w smallint);
INSERT INTO mixed_input VALUES (NULL,NULL,NULL,NULL),(0,1,2,4),(0,1,3,NULL),
    (0,NULL,5,-1),(65535,7,NULL,NULL),(65535,7,NULL,-32768);
CREATE TABLE mixed_sparse AS SELECT * FROM mixed_input UNION ALL SELECT -1,0::bigint,0::smallint,0::smallint;
SELECT analytics.convert_table('mixed_input','mixed_groups');
SELECT pg_temp.check_groups('SELECT r,sum(a),count(*),avg(w),count(DISTINCT u) FROM mixed_groups GROUP BY r ORDER BY r',true);
SELECT pg_temp.check_groups('SELECT r,count(DISTINCT u),avg(a),count(*),sum(a) FROM mixed_groups GROUP BY r ORDER BY r LIMIT 2',true);
SELECT analytics.convert_table('mixed_sparse','mixed_sparse_groups');
SELECT pg_temp.check_groups('SELECT r,sum(a),count(*),avg(w),count(DISTINCT u) FROM mixed_sparse_groups GROUP BY r ORDER BY r',true);
SELECT pg_temp.check_groups('SELECT r,sum(a),count(*) AS c,avg(w),count(DISTINCT u) FROM mixed_sparse_groups GROUP BY r ORDER BY c DESC,r DESC NULLS FIRST LIMIT 3',true);
SELECT pg_temp.check_groups('SELECT r,sum(a),count(*) AS c,avg(w),count(DISTINCT u) FROM mixed_sparse_groups GROUP BY r ORDER BY c DESC,r LIMIT 2 OFFSET 1',true);
-- The output rename retains the inner count ordering. Both one-row groups
-- tie at rank three and must reach the ordinary secondary sort.
DO $$
DECLARE inner_sql text := 'SELECT r,sum(a) AS s,count(*) AS c,avg(w) AS m,count(DISTINCT u) AS n FROM mixed_sparse_groups GROUP BY r ORDER BY c DESC,r LIMIT ';
    limit_rows integer; q text; expected_groups integer; actual jsonb;
BEGIN
    FOREACH limit_rows IN ARRAY ARRAY[2,3] LOOP
        q := 'SELECT * FROM (' || inner_sql || limit_rows || ') AS result(c0,c1,c2,c3,c4)';
        PERFORM pg_temp.check_groups(q,true);
        actual := analytics.profile_query(q);
        expected_groups := CASE limit_rows WHEN 2 THEN 2 ELSE 4 END;
        IF (actual#>>'{cache_usage,grouped_distinct_lists,groups}')::int IS DISTINCT FROM expected_groups THEN
            RAISE EXCEPTION 'unexpected group cutoff for %: %',q,actual;
        END IF;
    END LOOP;
END $$;
-- Two ClickBench AVG outputs used to lose one ULP during Arrow JSON decoding.
DO $$
DECLARE q text := 'SELECT CAST(2448459296 AS DOUBLE)/1542717 AS x, CAST(2268049635 AS DOUBLE)/1435578 AS y';
    expected jsonb := '{"x":1587.1085208758313,"y":1579.8860354505293}';
BEGIN
    IF (SELECT v FROM analytics.query(q) AS v) IS DISTINCT FROM expected
        OR analytics.profile_query(q)->'rows'->0 IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'float64 query output did not round-trip';
    END IF;
END $$;
ROLLBACK;
