\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
SET LOCAL analytics.integer_frequency_columns='["u"]';
CREATE TABLE subgroup_source AS
SELECT CASE WHEN i<3072 THEN -7 WHEN i<4096 THEN NULL ELSE i END::bigint AS u,
       CASE WHEN i%4=0 THEN NULL ELSE (i%4)::text END AS s
FROM generate_series(0,65535) i;
SELECT analytics.convert_table('subgroup_source','subgroup_fixture');
DO $test$
DECLARE
 q text := 'SELECT * FROM (SELECT u,s,count(*) n FROM subgroup_fixture GROUP BY u,s ORDER BY n DESC,u ASC NULLS LAST,s ASC NULLS LAST LIMIT 5) AS result(a,b,c)';
 direct jsonb;
 bounded jsonb;
BEGIN
 SET LOCAL analytics.frequency_summary=off;
 direct:=analytics.profile_query(q);
 SET LOCAL analytics.frequency_summary=on;
 bounded:=analytics.profile_query(q);
 ASSERT bounded->'rows'=direct->'rows',bounded::text;
 ASSERT bounded->'exact_top_count'->>'strategy' IS NOT DISTINCT FROM 'integer_subgroup_frequency',bounded::text;

 -- A limit larger than the number of provable winners must run the complete aggregate.
 q:=replace(q,'LIMIT 5','LIMIT 16');
 bounded:=analytics.profile_query(q);
 SET LOCAL analytics.frequency_summary=off;
 direct:=analytics.profile_query(q);
 ASSERT bounded->'rows'=direct->'rows',bounded::text;
 ASSERT bounded->'exact_top_count'->>'strategy' IS DISTINCT FROM 'integer_subgroup_frequency',bounded::text;
END $test$;
ROLLBACK;
