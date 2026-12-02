\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.encoded_counts=on;
CREATE TABLE extrema_input AS
SELECT CASE WHEN i<=131072 THEN NULL ELSE date '1969-01-01'+(i%900) END d,
       CASE WHEN i=1 THEN '-9223372036854775808'::bigint ELSE i::bigint END k,
       NULL::integer absent
FROM generate_series(1,262144) i;
SELECT analytics.convert_table('extrema_input','extrema');
CREATE FUNCTION pg_temp.check_bounds(q text, eligible boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE control jsonb; candidate jsonb;
BEGIN
    PERFORM set_config('analytics.direct_statistics','off',true);
    control := analytics.profile_query(q)->'rows';
    PERFORM set_config('analytics.direct_statistics','on',true);
    candidate := analytics.profile_query(q);
    ASSERT candidate->'rows'=control, candidate::text;
    ASSERT coalesce(candidate#>>'{encoded_counts,strategy}'='footer_extrema',false)=eligible,
           q||' '||(candidate->'encoded_counts')::text;
END $$;
SELECT pg_temp.check_bounds('SELECT min(d) AS first, max(d) AS last FROM extrema',true);
SELECT pg_temp.check_bounds('SELECT max(k), min(k) FROM extrema',true);
SELECT pg_temp.check_bounds('SELECT max(absent) FROM extrema',true);
SELECT pg_temp.check_bounds('SELECT min(k) FROM extrema WHERE k>0',false);
SELECT pg_temp.check_bounds('SELECT max(k) FILTER (WHERE d IS NULL) FROM extrema',false);
SELECT pg_temp.check_bounds('SELECT min(k) FROM extrema',true);
-- A statement-local aggregate can share a session with reusable scan plans.
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.physical_plan_cache_entries=4;
SET LOCAL analytics.direct_statistics=on;
DO $$
DECLARE scan_sql text := 'SELECT k FROM extrema WHERE k=12345';
        first_scan jsonb; bounds jsonb; second_scan jsonb;
BEGIN
    first_scan := analytics.profile_query(scan_sql);
    ASSERT first_scan->'rows'='[{"k":12345}]'::jsonb;
    bounds := analytics.profile_query('SELECT max(d) FROM extrema');
    ASSERT bounds#>>'{encoded_counts,strategy}'='footer_extrema';
    ASSERT (bounds#>>'{physical_plan_cache,hit}')::boolean IS FALSE;
    second_scan := analytics.profile_query(scan_sql);
    ASSERT second_scan->'rows'=first_scan->'rows';
    ASSERT (second_scan#>>'{physical_plan_cache,hit}')::boolean IS TRUE,
        'footer extrema evicted an unrelated scan';
END $$;
SAVEPOINT old_segments;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='extrema') AND ordinal=0;
SELECT pg_temp.check_bounds('SELECT min(k) FROM extrema',true);
ROLLBACK TO old_segments;
SELECT pg_temp.check_bounds('SELECT min(k) FROM extrema',true);
SELECT pg_temp.check_bounds('SELECT min(k) FROM extrema LIMIT 1 OFFSET 1',true);
CREATE TABLE extrema_empty(d date);
SELECT analytics.convert_table('extrema_empty','empty_dates');
SELECT pg_temp.check_bounds('SELECT min(d), max(d) FROM empty_dates',true);
ROLLBACK;
