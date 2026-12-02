\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
SET LOCAL analytics.row_group_rows=1024;
SET LOCAL analytics.metadata_cache_mb=128;
SET LOCAL analytics.physical_plan_cache=on;

-- Each row group has a different negative minimum. Multiple secondary
-- groups share the leading key and NULL keys straddle row-group boundaries.
CREATE TABLE minima_source AS
SELECT CASE WHEN i%23=0 THEN NULL ELSE (i/4-5200)::bigint END AS k,
       (i%3)::text AS label
FROM generate_series(1,32768) i;
CREATE TEMP TABLE minima_expected AS
SELECT k,label,count(*) AS n FROM minima_source GROUP BY k,label;
SELECT analytics.convert_table('minima_source','minima_fixture');

DO $test$
DECLARE
    statement text := 'SELECT k,label,count(*) n FROM minima_fixture GROUP BY k,label ORDER BY k ASC NULLS LAST,label,n LIMIT 7';
    direct jsonb;
    bounded jsonb;
BEGIN
    SET LOCAL analytics.integer_prepass=off;
    direct := analytics.profile_query(statement);
    SET LOCAL analytics.integer_prepass=on;
    bounded := analytics.profile_query(statement);
    ASSERT bounded->'rows' = direct->'rows', bounded::text;
    ASSERT bounded->'integer_prepass'->>'strategy' IS NOT DISTINCT FROM 'group_key_minima', bounded::text;

    -- With fewer than K distinct minima, a NULL group may belong in the result.
    statement := replace(statement,'LIMIT 7','LIMIT 40');
    bounded := analytics.profile_query(statement);
    SET LOCAL analytics.integer_prepass=off;
    direct := analytics.profile_query(statement);
    ASSERT bounded->'rows' = direct->'rows', bounded::text;
    ASSERT bounded->'integer_prepass'->>'strategy' IS DISTINCT FROM 'group_key_minima', bounded::text;
    -- An unordered limit can return any seven distinct, fully counted groups.
    SET LOCAL analytics.integer_prepass=on;
    bounded := analytics.profile_query('SELECT k,label,count(*) n FROM minima_fixture GROUP BY k,label LIMIT 7');
    ASSERT bounded->'integer_prepass'->>'strategy' IS NOT DISTINCT FROM 'group_key_minima', bounded::text;
    ASSERT (SELECT count(DISTINCT r) FROM jsonb_array_elements(bounded->'rows') r) = 7;
    ASSERT NOT EXISTS (
        SELECT 1 FROM jsonb_to_recordset(bounded->'rows') r(k bigint,label text,n bigint)
        WHERE NOT EXISTS (SELECT 1 FROM minima_expected e WHERE e.k IS NOT DISTINCT FROM r.k
            AND e.label IS NOT DISTINCT FROM r.label AND e.n = r.n)
    );
END $test$;
-- The lowest keys appear in two different files. Both files must contribute
-- to each final count; the two files whose values are all higher can be skipped.
CREATE TABLE minima_files AS
SELECT CASE WHEN i < 262144 THEN (i%131072)::bigint ELSE i::bigint END AS k
FROM generate_series(0,524287) i;
SELECT analytics.convert_table('minima_files','minima_files_fixture');
DO $test$
DECLARE
    statement text := 'SELECT k,count(*) n FROM minima_files_fixture GROUP BY k ORDER BY k LIMIT 3';
    p jsonb;
BEGIN
    SET LOCAL analytics.integer_prepass=on;
    PERFORM analytics.profile_query(statement);
    p := analytics.profile_query(statement);
    ASSERT (p->'rows') = '[{"k":0,"n":2},{"k":1,"n":2},{"k":2,"n":2}]'::jsonb, p::text;
    ASSERT (p->'integer_prepass'->>'pruned_files')::int IS NOT DISTINCT FROM 2, p::text;
END $test$;
ROLLBACK;
