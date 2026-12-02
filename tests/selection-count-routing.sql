\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE count_route_source AS SELECT i::bigint id,
 CASE WHEN i%7=0 THEN NULL WHEN i%3=0 THEN 'match' ELSE 'plain' END::text tag
 FROM generate_series(1,131073) i;
CREATE TABLE count_route_replacement AS SELECT 1::bigint id,'match'::text tag;
-- Conversion consumes the source; retain independent heap oracles first.
CREATE TEMP TABLE count_route_oracle AS TABLE count_route_source;
CREATE TEMP TABLE count_route_replacement_oracle AS TABLE count_route_replacement;
SELECT analytics.convert_table('count_route_source','count_route');
SELECT analytics.convert_table('count_route_replacement','count_route_new');
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.cache_limited_scans=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=on;
CREATE FUNCTION pg_temp.check_count_route(predicate text, source_table text DEFAULT 'count_route_oracle') RETURNS void LANGUAGE plpgsql AS $$
DECLARE sql text; expected jsonb; first_read jsonb; reused jsonb;
BEGIN
 sql:='SELECT COUNT(*) AS n FROM count_route WHERE '||predicate;
 PERFORM set_config('analytics.row_selection_cache','off',true);
 EXECUTE format('SELECT jsonb_build_array(jsonb_build_object(''n'',count(*))) FROM %I WHERE %s',source_table,predicate) INTO expected;
 ASSERT analytics.profile_query(sql)->'rows'=expected;
 PERFORM set_config('analytics.row_selection_cache','on',true);
 first_read:=analytics.profile_query(sql);
 reused:=analytics.profile_query(sql);
 ASSERT reused->'rows'=expected AND first_read->'rows'=expected;
 ASSERT (reused->'condition_cache'->>'hits')::int>0,reused::text;
 ASSERT (reused->'condition_cache'->'row_selections'->>'count_scan_bypasses')::int>0,reused::text;
 ASSERT (reused->'condition_cache'->'row_selections'->>'reuse_files')::int=0;
 ASSERT (reused->'condition_cache'->'row_selections'->>'capture_scans')::int=0;
 ASSERT (reused->>'read_bytes')::bigint=0;
END $$;
SELECT pg_temp.check_count_route('tag LIKE ''%match%''');
SELECT pg_temp.check_count_route('tag IS NULL');
SELECT pg_temp.check_count_route('id%2=0');
DO $$ BEGIN ASSERT analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE id<0')->'rows'='[{"n":0}]'::jsonb; END $$;
-- Disabling count reuse must retain the row-selection path.
SET LOCAL analytics.condition_count_cache=off;
SELECT analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE tag LIKE ''%match%''');
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE tag LIKE ''%match%''');
 ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files')::int>0,p::text;
 ASSERT (p->'condition_cache'->'row_selections'->>'count_scan_bypasses')::int=0;
END $$;
SET LOCAL analytics.condition_count_cache=on;
-- Nullable COUNT must preserve null semantics on the row-selection path.
DO $$ DECLARE p jsonb; expected jsonb; BEGIN
 SELECT jsonb_build_array(jsonb_build_object('n',count(tag))) INTO expected
 FROM count_route_oracle WHERE id%2=0;
 PERFORM analytics.profile_query('SELECT COUNT(tag) AS n FROM count_route WHERE id%2=0');
 p:=analytics.profile_query('SELECT COUNT(tag) AS n FROM count_route WHERE id%2=0');
 ASSERT p->'rows'=expected,p::text;
 ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files')::int>0,p::text;
 ASSERT (p->'condition_cache'->'row_selections'->>'count_scan_bypasses')::int=0,p::text;
END $$;
-- The parent condition-cache switch must also disable count routing.
SET LOCAL analytics.condition_cache=off;
DO $$ DECLARE p jsonb; expected jsonb; BEGIN
 SELECT jsonb_build_array(jsonb_build_object('n',count(*))) INTO expected
 FROM count_route_oracle WHERE tag LIKE '%match%';
 PERFORM analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE tag LIKE ''%match%''');
 p:=analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE tag LIKE ''%match%''');
 ASSERT p->'rows'=expected,p::text;
 ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files')::int>0,p::text;
 ASSERT (p->'condition_cache'->'row_selections'->>'count_scan_bypasses')::int=0,p::text;
END $$;
SET LOCAL analytics.condition_cache=on;
SAVEPOINT prior_snapshot;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='count_route') AND ordinal<>0;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='count_route_new') AND ordinal=0)
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='count_route') AND ordinal=0;
SELECT pg_temp.check_count_route('tag LIKE ''%match%''','count_route_replacement_oracle');
DO $$ BEGIN ASSERT analytics.profile_query('SELECT COUNT(*) AS n FROM count_route WHERE tag LIKE ''%match%''')->'rows'='[{"n":1}]'::jsonb; END $$;
ROLLBACK TO prior_snapshot;
SELECT pg_temp.check_count_route('tag LIKE ''%match%''');
ROLLBACK;
