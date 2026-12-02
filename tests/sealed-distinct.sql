\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.distinct_column='phrase';
SET LOCAL analytics.physical_plan_cache=on;
CREATE TABLE sd_input AS
SELECT i, CASE i % 4 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'é' ELSE 'pear' END AS phrase
FROM generate_series(1,150000) i;
SELECT analytics.convert_table('sd_input','sd_hits');
CREATE TABLE sd_single AS SELECT 1 AS i, '梨'::text AS phrase;
SELECT analytics.convert_table('sd_single','sd_one');
CREATE TABLE sd_empty(i integer, phrase text);
SELECT analytics.convert_table('sd_empty','sd_zero');
RESET analytics.distinct_column;
CREATE TABLE sd_legacy AS SELECT 1 AS i, 'old'::text AS phrase;
SELECT analytics.convert_table('sd_legacy','sd_old');
CREATE FUNCTION pg_temp.sd_check(q text, n bigint, fast boolean)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE p jsonb;
BEGIN
 FOR i IN 1..2 LOOP
  p := analytics.profile_query(q);
  ASSERT p->'rows' = jsonb_build_array(jsonb_build_object('n',n)), p::text;
  ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean IS NOT DISTINCT FROM fast, p::text;
  IF fast THEN ASSERT NOT (p->'physical_plan_cache'->>'hit')::boolean; END IF;
 END LOOP;
END $$;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits',3,true);
SELECT pg_temp.sd_check('SELECT * FROM (SELECT count(DISTINCT phrase) FROM sd_hits) AS result(n)',3,true);
SELECT pg_temp.sd_check('SELECT * FROM (SELECT count(DISTINCT phrase) FROM sd_hits WHERE i=2) AS result(n)',1,false);
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase)+7 AS n FROM sd_hits',10,true);
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits WHERE i=2',1,false);
SELECT pg_temp.sd_check('SELECT count(DISTINCT i) AS n FROM sd_hits',150000,false);
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_zero',0,true);
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_old',1,false);
SET LOCAL analytics.sealed_distinct=off;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits',3,false);
SET LOCAL analytics.sealed_distinct=on;
SAVEPOINT replace_segment;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments s JOIN analytics.tables t ON s.table_id=t.id WHERE t.name='sd_one')
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='sd_hits') AND ordinal=0;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits',4,true);
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments s JOIN analytics.tables t ON s.table_id=t.id WHERE t.name='sd_old')
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='sd_hits') AND ordinal=0;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits',4,false);
ROLLBACK TO replace_segment;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_hits',3,true);
SET LOCAL analytics.distinct_column='phrase';
CREATE TABLE sd_wide AS SELECT i::text AS phrase FROM generate_series(1,900000) i;
SELECT analytics.convert_table('sd_wide','sd_many');
SET LOCAL analytics.memory_limit_mb=16;
SELECT pg_temp.sd_check('SELECT count(DISTINCT phrase) AS n FROM sd_many',900000,true);
DO $$
DECLARE p jsonb;
BEGIN
 p := analytics.profile_query('SELECT count(DISTINCT phrase) AS n FROM sd_many');
 ASSERT (p->'cache_usage'->>'sealed_distinct_passes')::integer > 1, p::text;
END $$;

SET LOCAL analytics.distinct_column='k';
CREATE TABLE sd_int AS SELECT CASE i%5 WHEN 0 THEN NULL WHEN 1 THEN '-9223372036854775808'::bigint
    WHEN 2 THEN '9223372036854775807'::bigint WHEN 3 THEN -1 ELSE 0 END AS k
    FROM generate_series(1,265000) i;
SELECT analytics.convert_table('sd_int','unsorted_keys');
SELECT pg_temp.sd_check('SELECT count(DISTINCT k) AS n FROM unsorted_keys',4,true);
SELECT pg_temp.sd_check('SELECT count(DISTINCT k) AS n FROM unsorted_keys WHERE k<0',2,false);
SAVEPOINT bad_int_header;
UPDATE analytics.segments SET data=set_byte(data,4,0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='unsorted_keys') AND ordinal=1;
SELECT pg_temp.sd_check('SELECT count(DISTINCT k) AS n FROM unsorted_keys',4,false);
ROLLBACK TO bad_int_header;
CREATE TABLE sd_null_int(k smallint);
INSERT INTO sd_null_int VALUES (NULL),(NULL);
SELECT analytics.convert_table('sd_null_int','null_int_keys');
SELECT pg_temp.sd_check('SELECT count(DISTINCT k) AS n FROM null_int_keys',0,true);
CREATE TABLE sd_empty_int(k integer);
SELECT analytics.convert_table('sd_empty_int','empty_int_keys');
SELECT pg_temp.sd_check('SELECT count(DISTINCT k) AS n FROM empty_int_keys',0,true);
ROLLBACK;
