\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.integer_frequency_columns='["a","b"]';
CREATE TABLE totals_heap(a smallint,b integer);
INSERT INTO totals_heap SELECT CASE WHEN i%7<>0 THEN (i%29-13)::smallint END,
    CASE WHEN i%11<>0 THEN (i%2003-1001) END FROM generate_series(1,262150) i;
CREATE TEMP TABLE expected_totals AS SELECT sum(a)::bigint AS s,count(*) AS n,avg(b)::float8 AS u,count(b) AS nb FROM totals_heap;
SELECT analytics.convert_table('totals_heap','totals');
CREATE FUNCTION pg_temp.check_totals(q text,admitted boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE control jsonb; candidate jsonb;
BEGIN
    PERFORM set_config('analytics.encoded_counts','off',true);
    control:=analytics.profile_query(q)->'rows';
    PERFORM set_config('analytics.encoded_counts','on',true);
    candidate:=analytics.profile_query(q);
    ASSERT candidate->'rows'=control, candidate::text;
    ASSERT COALESCE(candidate->'encoded_counts'->>'strategy'='integer_conversion_totals',false)=admitted,candidate::text;
END $$;
SELECT pg_temp.check_totals('SELECT sum(a) AS s,count(*) AS n,avg(b) AS u,count(b) AS nb FROM totals',true);
SELECT pg_temp.check_totals('SELECT sum(b) AS s, sum(b + 1) AS next, sum(b + 89) AS shifted FROM totals',true);
DO $$ BEGIN
    ASSERT analytics.profile_query('SELECT sum(a) AS s,count(*) AS n,avg(b) AS u,count(b) AS nb FROM totals')->'rows' =
           (SELECT jsonb_agg(to_jsonb(x)) FROM expected_totals x);
END $$;
SELECT pg_temp.check_totals('SELECT sum(b),avg(a) FROM totals WHERE a<0',false);
SELECT pg_temp.check_totals('SELECT sum(a),avg(DISTINCT b) FROM totals',false);
SAVEPOINT stable_segments;
DELETE FROM analytics.segments WHERE ordinal=0 AND table_id=(SELECT id FROM analytics.tables WHERE name='totals');
SELECT pg_temp.check_totals('SELECT sum(a),avg(b) FROM totals',false);
ROLLBACK TO stable_segments;
SELECT pg_temp.check_totals('SELECT sum(a),avg(b) FROM totals',true);
-- A legacy header has zero padding in the space used by the optional totals.
UPDATE analytics.segments SET data=set_byte(data,4+40+1+1+8+8+1+29*16+12,0)
WHERE ordinal=2 AND table_id=(SELECT id FROM analytics.tables WHERE name='totals');
SELECT pg_temp.check_totals('SELECT sum(a),avg(b) FROM totals',false);
CREATE TABLE totals_empty(a smallint,b integer);
SELECT analytics.convert_table('totals_empty','empty_totals');
SELECT pg_temp.check_totals('SELECT sum(a),avg(b),count(*) FROM empty_totals',true);
SELECT pg_temp.check_totals('SELECT sum(b) AS s, sum(b + 1) AS next, sum(b + 89) AS shifted FROM empty_totals',true);
CREATE TABLE totals_null AS SELECT NULL::smallint a,NULL::integer b FROM generate_series(1,73);
SELECT analytics.convert_table('totals_null','null_totals');
SELECT pg_temp.check_totals('SELECT sum(a),avg(b),count(b),count(*) FROM null_totals',true);
SELECT pg_temp.check_totals('SELECT sum(b) AS s, sum(b + 1) AS next, sum(b + 89) AS shifted FROM null_totals',true);
-- The format's largest directory shares the same fixed-size file block.
DO $$
DECLARE k text:=repeat('x',63);
BEGIN
    EXECUTE format('CREATE TABLE long_totals(%I integer)',k);
    EXECUTE 'INSERT INTO long_totals SELECT generate_series(-150,150)';
    PERFORM set_config('analytics.integer_frequency_columns',jsonb_build_array(k)::text,true);
    PERFORM analytics.convert_table('long_totals','wide_header');
    PERFORM pg_temp.check_totals(format('SELECT sum(%I),avg(%I) FROM wide_header',k,k),true);
END $$;
ROLLBACK;
