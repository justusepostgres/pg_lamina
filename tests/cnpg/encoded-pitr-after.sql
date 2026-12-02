\set ON_ERROR_STOP on
CREATE TABLE encoded_pitr_later_source(id bigint, label text);
INSERT INTO encoded_pitr_later_source VALUES (42,'must not be restored');
SELECT analytics.convert_table('encoded_pitr_later_source','encoded_pitr_later');
DELETE FROM analytics.tables WHERE name='encoded_pitr_keep';
DO $$ BEGIN
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='encoded_pitr_keep');
 ASSERT EXISTS(SELECT FROM analytics.tables WHERE name='encoded_pitr_later');
END $$;
SELECT pg_walfile_name(pg_current_wal_lsn());
SELECT pg_switch_wal();
