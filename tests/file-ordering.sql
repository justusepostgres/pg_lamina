\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
CREATE TABLE order_input(k bigint, label text);
INSERT INTO order_input
SELECT i, CASE WHEN i % 5000 = 0 THEN 'hit' ELSE 'miss' END
FROM generate_series(1, 270000) i ORDER BY i DESC;
SELECT analytics.convert_table_sorted('order_input','sort_policy',ARRAY['k']);
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.row_selection_cache=on;
DO $$
DECLARE
    policy text;
    result jsonb;
    query text := 'SELECT k FROM sort_policy WHERE label LIKE ''%hit%'' ORDER BY k DESC LIMIT 3';
BEGIN
    ASSERT current_setting('analytics.use_file_ordering') = 'on';
    FOREACH policy IN ARRAY ARRAY['on','off','off','on'] LOOP
        PERFORM set_config('analytics.use_file_ordering',policy,true);
        SELECT analytics.profile_query(query) INTO result;
        ASSERT result->'rows' = '[{"k":270000},{"k":265000},{"k":260000}]'::jsonb;
    END LOOP;
END $$;
ROLLBACK;
