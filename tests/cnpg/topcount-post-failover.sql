\set ON_ERROR_STOP on
CREATE TABLE cnpg_topcount_v1_after_promotion_source(id bigint, label text);
INSERT INTO cnpg_topcount_v1_after_promotion_source VALUES (1,'世界'),(2,NULL),(3,'');
BEGIN;
SELECT analytics.convert_table('cnpg_topcount_v1_after_promotion_source','cnpg_topcount_v1_rolled_back');
ROLLBACK;
DO $$ BEGIN
 ASSERT to_regclass('cnpg_topcount_v1_after_promotion_source') IS NOT NULL;
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='cnpg_topcount_v1_rolled_back');
END $$;
SET analytics.column_compression='{"label":"lz4"}';
SELECT analytics.convert_table('cnpg_topcount_v1_after_promotion_source','cnpg_topcount_v1_post_promotion');
DO $$ BEGIN
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM cnpg_topcount_v1_post_promotion') q)='3';
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM cnpg_topcount_v1_post_promotion WHERE id=1') q)='世界';
END $$;
