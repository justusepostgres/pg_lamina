\set ON_ERROR_STOP on
CREATE TABLE cnpg_pitr_later_source(id bigint, label text);
INSERT INTO cnpg_pitr_later_source VALUES (42,'must not be restored');
SELECT analytics.convert_table('cnpg_pitr_later_source','cnpg_pitr_later');
DELETE FROM analytics.tables WHERE name='cnpg_events';
DO $$ BEGIN
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='cnpg_events');
 ASSERT EXISTS(SELECT FROM analytics.tables WHERE name='cnpg_pitr_later');
END $$;
SELECT pg_walfile_name(pg_current_wal_lsn());
SELECT pg_switch_wal();
