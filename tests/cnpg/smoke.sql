\set ON_ERROR_STOP on
CREATE EXTENSION IF NOT EXISTS pg_analytics;
CREATE TABLE cnpg_source(id bigint, url text, payload text);
INSERT INTO cnpg_source
SELECT i, 'https://example.test/'||i,
       CASE WHEN i%7=0 THEN NULL ELSE '世界-'||i END
FROM generate_series(1,131073) i;
SET analytics.column_compression='{"url":"lz4"}';
SELECT analytics.convert_table_sorted('cnpg_source','cnpg_events',ARRAY['id']);
RESET analytics.column_compression;
DO $$ BEGIN
 ASSERT to_regclass('cnpg_source') IS NULL;
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM cnpg_events') q)='131073';
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM cnpg_events WHERE payload IS NULL') q)='18724';
 ASSERT (SELECT q->>'payload' FROM analytics.query('SELECT payload FROM cnpg_events WHERE id=131073') q)='世界-131073';
END $$;
