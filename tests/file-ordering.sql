\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_lamina';
CREATE TABLE order_input(k bigint, label text);
INSERT INTO order_input
SELECT i, CASE WHEN i % 5000 = 0 THEN 'hit' ELSE 'miss' END
FROM generate_series(1, 270000) i ORDER BY i DESC;
SELECT lamina.convert_table_sorted('order_input','sort_policy',ARRAY['k']);
SET LOCAL lamina.physical_plan_cache=on;
SET LOCAL lamina.row_selection_cache=on;
DO $$
DECLARE
    policy text;
    result jsonb;
    query text := 'SELECT k FROM sort_policy WHERE label LIKE ''%hit%'' ORDER BY k DESC LIMIT 3';
BEGIN
    ASSERT current_setting('lamina.use_file_ordering') = 'on';
    FOREACH policy IN ARRAY ARRAY['on','off','off','on'] LOOP
        PERFORM set_config('lamina.use_file_ordering',policy,true);
        SELECT lamina.profile_query(query) INTO result;
        ASSERT result->'rows' = '[{"k":270000},{"k":265000},{"k":260000}]'::jsonb;
    END LOOP;
END $$;
ROLLBACK;
