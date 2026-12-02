\set ON_ERROR_STOP on
CREATE TABLE topcount_pitr_keep_source(id bigint, label text);
INSERT INTO topcount_pitr_keep_source VALUES (1,'復元-世界'),(2,NULL),(3,'');
SET analytics.column_compression='{"label":"lz4"}';
SELECT analytics.convert_table('topcount_pitr_keep_source','topcount_pitr_keep');
CREATE TABLE topcount_pitr_rollback_source(id bigint, label text);
INSERT INTO topcount_pitr_rollback_source VALUES (9,'rollback remains heap');
BEGIN;
SELECT analytics.convert_table('topcount_pitr_rollback_source','topcount_pitr_rolled_back');
ROLLBACK;
DO $$ BEGIN
 ASSERT to_regclass('topcount_pitr_keep_source') IS NULL;
 ASSERT to_regclass('topcount_pitr_rollback_source') IS NOT NULL;
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='topcount_pitr_rolled_back');
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM topcount_pitr_keep WHERE id=1') q)='復元-世界';
END $$;
SELECT pg_create_restore_point('lamina_topcount_before_later_v1');
