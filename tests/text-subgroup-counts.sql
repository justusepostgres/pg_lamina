\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.frequency_column='phrase';
CREATE TABLE subgroup_input AS
SELECT CASE WHEN i%5=0 THEN NULL WHEN i%7=0 THEN '' ELSE 'popular' END AS phrase,
       CASE WHEN i%3=0 THEN NULL ELSE (i%3)::smallint END AS engine
FROM generate_series(1,2400) i;
SELECT analytics.convert_table('subgroup_input','subgroups');
CREATE FUNCTION pg_temp.check_subgroups(q text, expected boolean) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE baseline jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.frequency_summary','off',true);
    baseline := analytics.profile_query(q);
    PERFORM set_config('analytics.frequency_summary','on',true);
    actual := analytics.profile_query(q);
    IF (actual->'rows') IS DISTINCT FROM (baseline->'rows') OR
       coalesce(actual#>>'{exact_top_count,strategy}'='text_subgroup_counts',false) <> expected THEN
        RAISE EXCEPTION 'unexpected subgroup result for %: %',q,actual;
    END IF;
END;
$$;
SELECT pg_temp.check_subgroups($q$SELECT engine,phrase,count(*) n FROM subgroups WHERE phrase<>'' GROUP BY engine,phrase ORDER BY n DESC,engine LIMIT 3$q$,true);
SELECT pg_temp.check_subgroups($q$SELECT * FROM (SELECT count(*) n,phrase,engine FROM subgroups WHERE phrase<>'' GROUP BY phrase,engine ORDER BY n DESC,engine LIMIT 3) ranked(total,p,e)$q$,true);
SELECT pg_temp.check_subgroups($q$SELECT engine,phrase,count(*) n FROM subgroups GROUP BY engine,phrase ORDER BY n DESC,engine,phrase LIMIT 3$q$,false);
SELECT pg_temp.check_subgroups($q$SELECT engine,phrase,count(engine) n FROM subgroups WHERE phrase<>'' GROUP BY engine,phrase ORDER BY n DESC,engine LIMIT 3$q$,false);
CREATE TABLE tied_input AS
SELECT CASE WHEN i<=20 THEN 'popular' ELSE repeat('x',600) END AS phrase,
       CASE WHEN i<=10 THEN 1 ELSE 2 END AS engine
FROM generate_series(1,30) i;
SELECT analytics.convert_table('tied_input','tied_groups');
SELECT pg_temp.check_subgroups($q$SELECT phrase,engine,count(*) n FROM tied_groups WHERE phrase<>'' GROUP BY phrase,engine ORDER BY n DESC,phrase,engine LIMIT 2$q$,false);
ROLLBACK;
