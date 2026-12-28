-- Upgrade pg_lamina from 0.3.1 to 0.4.0:
-- Add Format v2 direct columnar part catalog (`lamina.parts`) and allow format_version = 2.

ALTER TABLE lamina.tables DROP CONSTRAINT IF EXISTS tables_format_version_check;
ALTER TABLE lamina.tables ADD CONSTRAINT tables_format_version_check CHECK (format_version IN (1, 2));

CREATE TABLE IF NOT EXISTS lamina.parts (
    table_id bigint NOT NULL REFERENCES lamina.tables(id) ON DELETE CASCADE,
    part_id bigint NOT NULL,
    rel_path text NOT NULL,
    row_count bigint NOT NULL,
    byte_size bigint NOT NULL,
    granule_count integer NOT NULL,
    min_key bytea,
    max_key bytea,
    PRIMARY KEY (table_id, part_id)
);

REVOKE ALL ON TABLE lamina.parts FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('lamina.parts', '');

CREATE TABLE IF NOT EXISTS lamina.sync_state (
    table_id bigint PRIMARY KEY REFERENCES lamina.tables(id) ON DELETE CASCADE,
    pending_inserts bigint NOT NULL DEFAULT 0,
    needs_rebuild boolean NOT NULL DEFAULT false,
    next_part_id bigint NOT NULL DEFAULT 0,
    dirty_since timestamptz,
    last_reconciled_at timestamptz,
    last_error text
);
REVOKE ALL ON TABLE lamina.sync_state FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('lamina.sync_state', '');

CREATE OR REPLACE FUNCTION lamina.reconcile_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'reconcile_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.reconcile_table(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.reconcile_all()
RETURNS bigint AS 'MODULE_PATHNAME', 'reconcile_all_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.reconcile_all() FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina._before_delete_table_trigger()
RETURNS trigger AS $$
DECLARE
    qsrc text;
BEGIN
    IF OLD.source_relid IS NOT NULL THEN
        SELECT format('%I.%I', n.nspname, c.relname) INTO qsrc
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.oid = OLD.source_relid;
        IF qsrc IS NOT NULL THEN
            BEGIN
                EXECUTE format('DROP TRIGGER IF EXISTS _lamina_insert_%s ON %s', OLD.id, qsrc);
                EXECUTE format('DROP TRIGGER IF EXISTS _lamina_mutate_%s ON %s', OLD.id, qsrc);
            EXCEPTION
                WHEN undefined_table THEN NULL;
            END;
        END IF;
    END IF;
    RETURN OLD;
END;
$$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._before_delete_table_trigger() FROM PUBLIC;

DROP TRIGGER IF EXISTS _lamina_tables_before_cleanup ON lamina.tables;
CREATE TRIGGER _lamina_tables_before_cleanup
BEFORE DELETE ON lamina.tables
FOR EACH ROW EXECUTE FUNCTION lamina._before_delete_table_trigger();

CREATE OR REPLACE FUNCTION lamina._cleanup_tables_truncate_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_cleanup_tables_truncate_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._cleanup_tables_truncate_trigger() FROM PUBLIC;

DROP TRIGGER IF EXISTS _lamina_tables_truncate_cleanup ON lamina.tables;
CREATE TRIGGER _lamina_tables_truncate_cleanup
BEFORE TRUNCATE ON lamina.tables
FOR EACH STATEMENT EXECUTE FUNCTION lamina._cleanup_tables_truncate_trigger();

CREATE OR REPLACE FUNCTION lamina._ensure_loaded()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_ensure_loaded_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._ensure_loaded() FROM PUBLIC;

DROP EVENT TRIGGER IF EXISTS _lamina_ensure_loaded;
CREATE EVENT TRIGGER _lamina_ensure_loaded
ON ddl_command_start
WHEN TAG IN ('DROP EXTENSION', 'DROP SCHEMA', 'DROP TABLE', 'DROP OWNED')
EXECUTE FUNCTION lamina._ensure_loaded();

DROP FUNCTION IF EXISTS lamina.ingest_csv(text, text, text[], regclass, boolean, text);
DROP FUNCTION IF EXISTS lamina.ingest_tsv(text, text, text[], regclass, boolean);
DROP FUNCTION IF EXISTS lamina.attach_staging_table(regclass, text);
DROP FUNCTION IF EXISTS lamina.detach_staging_table(regclass, text);
