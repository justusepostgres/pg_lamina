-- 0.4.1: track parts created by lamina.append_table so a full rebuild from the
-- linked heap source does not silently discard appended rows.
ALTER TABLE lamina.parts ADD COLUMN IF NOT EXISTS is_appended boolean NOT NULL DEFAULT false;

-- 0.4.1 (Finding #10): track linked source heap relfilenode and install DDL/rewrite
-- event triggers so heap-rewriting and schema-altering ALTER TABLE commands mark
-- lamina.sync_state dirty for rebuild.
ALTER TABLE lamina.tables ADD COLUMN IF NOT EXISTS source_relfilenode oid;

UPDATE lamina.tables t
SET source_relfilenode = c.relfilenode
FROM pg_catalog.pg_class c
WHERE t.format_version = 2
  AND t.source_relid = c.oid
  AND t.source_relfilenode IS NULL;

DROP EVENT TRIGGER IF EXISTS _lamina_ensure_loaded;
CREATE EVENT TRIGGER _lamina_ensure_loaded
ON ddl_command_start
WHEN TAG IN ('DROP EXTENSION', 'DROP SCHEMA', 'DROP TABLE', 'DROP OWNED', 'ALTER TABLE')
EXECUTE FUNCTION lamina._ensure_loaded();

CREATE OR REPLACE FUNCTION lamina._table_rewrite_trigger()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_table_rewrite_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._table_rewrite_trigger() FROM PUBLIC;

DROP EVENT TRIGGER IF EXISTS _lamina_table_rewrite;
CREATE EVENT TRIGGER _lamina_table_rewrite
ON table_rewrite
EXECUTE FUNCTION lamina._table_rewrite_trigger();

CREATE OR REPLACE FUNCTION lamina._ddl_command_end_trigger()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_ddl_command_end_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._ddl_command_end_trigger() FROM PUBLIC;

DROP EVENT TRIGGER IF EXISTS _lamina_ddl_command_end;
CREATE EVENT TRIGGER _lamina_ddl_command_end
ON ddl_command_end
WHEN TAG IN ('ALTER TABLE')
EXECUTE FUNCTION lamina._ddl_command_end_trigger();
