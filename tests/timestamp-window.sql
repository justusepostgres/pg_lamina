\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
SET LOCAL analytics.physical_plan_cache = on;
CREATE TABLE window_source AS
SELECT i AS id, CASE WHEN i < 6 THEN timestamp '2020-01-01' END AS t,
       CASE WHEN i < 3 THEN 'first' WHEN i >= 6 THEN 'undated' ELSE 'other' END AS label,
       i AS a, i AS b, i AS c, i AS d, i AS e, i AS f, i AS g,
       i AS h, i AS j, i AS k, i AS l, i AS m, i AS n
FROM generate_series(1,12) i;
SELECT analytics.convert_table('window_source','window_fixture');
DO $test$
DECLARE
 scenario record;
 q text;
 direct jsonb;
 bounded jsonb;
BEGIN
 FOR scenario IN SELECT * FROM (VALUES
   ('%', 't ASC NULLS LAST,id DESC LIMIT 2', true),
   ('%', 't ASC NULLS LAST,id DESC LIMIT 9', true),
   ('undated', 't ASC NULLS LAST,id DESC LIMIT 3', true),
   ('missing', 't ASC NULLS LAST,id DESC LIMIT 2', true),
   ('%', 't DESC NULLS LAST,id DESC LIMIT 2', false),
   ('%', 't ASC NULLS FIRST,id DESC LIMIT 2', false),
   ('%', 't ASC NULLS LAST,id DESC LIMIT 2 OFFSET 1', false)
 ) AS cases(pattern,ordering,eligible)
 LOOP
   q := format('SELECT * FROM window_fixture WHERE label LIKE %L ORDER BY %s',
               scenario.pattern,scenario.ordering);
   SET LOCAL analytics.timestamp_window = off;
   direct := analytics.profile_query(q);
   SET LOCAL analytics.timestamp_window = on;
   bounded := analytics.profile_query(q);
   ASSERT bounded->'rows' = direct->'rows', q;
   ASSERT ((bounded->'phases_ms') ? 'timestamp_window') = scenario.eligible, q;
 END LOOP;
END $test$;
ROLLBACK;
