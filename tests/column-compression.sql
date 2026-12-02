\set ON_ERROR_STOP on
LOAD 'pg_lamina';
CREATE TABLE column_codec_source(id bigint, "odd.name" text, plain text);
INSERT INTO column_codec_source SELECT i,CASE WHEN i%3=0 THEN NULL ELSE '世界'||i END,'payload'||i FROM generate_series(1,131073) i;
SET lamina.column_compression='{"odd.name":"lz4","id":"zstd"}';
SELECT lamina.convert_table_sorted('column_codec_source','column_codec',ARRAY['id']);
RESET lamina.column_compression;
DO $$ BEGIN
 ASSERT current_setting('lamina.column_compression')='{}';
 ASSERT (SELECT count(*) FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='column_codec'))=2;
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM column_codec') q)='131073';
 ASSERT (SELECT q->>'v' FROM lamina.query('SELECT "odd.name" AS v FROM column_codec WHERE id=131072') q)='世界131072';
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM column_codec WHERE "odd.name" IS NULL') q)='43691';
END $$;
CREATE TABLE column_codec_empty(id bigint);
DO $$ DECLARE setting text; rejected boolean; BEGIN
 FOREACH setting IN ARRAY ARRAY['[]','null','{"missing":"lz4"}','{"id":"snappy"}','{"id":4}','{broken'] LOOP
  PERFORM set_config('lamina.column_compression',setting,true);
  rejected:=false;
  BEGIN
   PERFORM lamina.convert_table('column_codec_empty','must_not_exist_codec');
  EXCEPTION WHEN OTHERS THEN rejected:=true;
  END;
  ASSERT rejected,setting;
  ASSERT to_regclass('column_codec_empty') IS NOT NULL;
  ASSERT NOT EXISTS(SELECT FROM lamina.tables WHERE name='must_not_exist_codec');
 END LOOP;
END $$;
RESET lamina.column_compression;
BEGIN;
SET LOCAL lamina.storage_compression='lz4';
SET LOCAL lamina.column_compression='{"id":"zstd"}';
SELECT lamina.convert_table('column_codec_empty','codec_rollback');
ROLLBACK;
DO $$ BEGIN
 ASSERT to_regclass('column_codec_empty') IS NOT NULL;
 ASSERT NOT EXISTS(SELECT FROM lamina.tables WHERE name='codec_rollback');
END $$;
