\set ON_ERROR_STOP on
DO $$ BEGIN
 ASSERT NOT pg_is_in_recovery();
 ASSERT to_regclass('cnpg_pitr_keep_source') IS NULL;
 ASSERT to_regclass('cnpg_pitr_later_source') IS NULL;
 ASSERT to_regclass('cnpg_pitr_rollback_source') IS NOT NULL;
 ASSERT (SELECT label FROM cnpg_pitr_rollback_source WHERE id=9)='rollback remains heap';
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name IN ('cnpg_pitr_rolled_back','cnpg_pitr_later'));
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM cnpg_pitr_keep') q)='3';
 ASSERT (SELECT q->>'label' FROM analytics.query('SELECT label FROM cnpg_pitr_keep WHERE id=1') q)='復元-世界';
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM cnpg_pitr_keep WHERE label IS NULL') q)='1';
END $$;
-- Run verify.sql after this file to check original data and export catalog hashes.
