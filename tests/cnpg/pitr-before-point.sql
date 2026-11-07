\set ON_ERROR_STOP on
CREATE TABLE cnpg_pitr_keep_source(id bigint, label text);
INSERT INTO cnpg_pitr_keep_source VALUES (1,'復元-世界'),(2,NULL),(3,'');
SET analytics.column_compression='{"label":"lz4"}';
SELECT analytics.convert_table('cnpg_pitr_keep_source','cnpg_pitr_keep');
CREATE TABLE cnpg_pitr_rollback_source(id bigint, label text);
INSERT INTO cnpg_pitr_rollback_source VALUES (9,'rollback remains heap');
BEGIN;
SELECT analytics.convert_table('cnpg_pitr_rollback_source','cnpg_pitr_rolled_back');
ROLLBACK;
DO $$ BEGIN
 ASSERT to_regclass('cnpg_pitr_keep_source') IS NULL;
 ASSERT to_regclass('cnpg_pitr_rollback_source') IS NOT NULL;
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='cnpg_pitr_rolled_back');
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM cnpg_pitr_keep WHERE id=1') q)='復元-世界';
END $$;
SELECT pg_create_restore_point('lamina_before_later_conversion_v1');
