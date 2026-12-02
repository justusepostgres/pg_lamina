\set ON_ERROR_STOP on
-- SQL catalog upgrade using the currently deployed library on both versions.
CREATE EXTENSION pg_lamina VERSION '0.1.0';
CREATE TABLE upgrade_source(id bigint, label text);
INSERT INTO upgrade_source
SELECT i, CASE WHEN i%7=0 THEN NULL ELSE '移行-'||i END
FROM generate_series(1,131073) i;
SELECT lamina.convert_table('upgrade_source','upgrade_existing');
CREATE TABLE upgrade_expected AS
SELECT ordinal, encode(sha256(data),'hex') AS sha256
FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='upgrade_existing');
DO $$ BEGIN
 ASSERT (SELECT extversion FROM pg_extension WHERE extname='pg_lamina')='0.1.0';
 ASSERT (SELECT count(*) FROM upgrade_expected)=2;
 ASSERT to_regprocedure('lamina.convert_table_sorted(regclass,text,text[])') IS NULL;
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM upgrade_existing') q)='131073';
END $$;

BEGIN;
ALTER EXTENSION pg_lamina UPDATE TO '0.2.0';
DO $$ BEGIN
 ASSERT (SELECT extversion FROM pg_extension WHERE extname='pg_lamina')='0.2.0';
 ASSERT to_regprocedure('lamina.convert_table_sorted(regclass,text,text[])') IS NOT NULL;
END $$;
ROLLBACK;
DO $$ BEGIN
 ASSERT (SELECT extversion FROM pg_extension WHERE extname='pg_lamina')='0.1.0';
 ASSERT to_regprocedure('lamina.convert_table_sorted(regclass,text,text[])') IS NULL;
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM upgrade_existing') q)='131073';
END $$;

ALTER EXTENSION pg_lamina UPDATE TO '0.2.0';
CREATE TABLE upgrade_new_source(id bigint, label text);
INSERT INTO upgrade_new_source VALUES (3,'新しい'),(1,NULL),(2,'');
SET lamina.column_compression='{"label":"lz4"}';
SELECT lamina.convert_table_sorted('upgrade_new_source','upgrade_new',ARRAY['id']);
