ALTER TABLE lamina.tables
    ADD COLUMN sort_keys text[],
    ADD COLUMN source_schema jsonb,
    ADD COLUMN config jsonb,
    ADD COLUMN source_relid oid,
    ADD COLUMN delta_table text;

CREATE FUNCTION lamina.append_table(source regclass, destination text, cleanup text DEFAULT 'drop')
RETURNS bigint AS 'MODULE_PATHNAME', 'append_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.append_table(regclass, text, text) FROM PUBLIC;

CREATE FUNCTION lamina.compact_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'compact_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.compact_table(text) FROM PUBLIC;

CREATE FUNCTION lamina.attach_staging_table(source regclass, destination text)
RETURNS void AS 'MODULE_PATHNAME', 'attach_staging_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.attach_staging_table(regclass, text) FROM PUBLIC;

CREATE FUNCTION lamina.detach_staging_table(source regclass, destination text)
RETURNS void AS 'MODULE_PATHNAME', 'detach_staging_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.detach_staging_table(regclass, text) FROM PUBLIC;

CREATE FUNCTION lamina.flush_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'flush_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.flush_table(text) FROM PUBLIC;

CREATE FUNCTION lamina._ingest_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_ingest_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._ingest_trigger() FROM PUBLIC;

CREATE FUNCTION lamina._cleanup_table_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_cleanup_table_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._cleanup_table_trigger() FROM PUBLIC;

CREATE TRIGGER _lamina_tables_cleanup
AFTER DELETE ON lamina.tables
FOR EACH ROW EXECUTE FUNCTION lamina._cleanup_table_trigger();
