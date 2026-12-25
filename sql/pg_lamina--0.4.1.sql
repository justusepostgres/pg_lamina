CREATE SCHEMA lamina;
REVOKE ALL ON SCHEMA lamina FROM PUBLIC;

CREATE TABLE lamina.tables (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    source_name text NOT NULL,
    row_count bigint NOT NULL DEFAULT 0,
    format_version integer NOT NULL DEFAULT 1 CHECK (format_version IN (1, 2)),
    created_at timestamptz NOT NULL DEFAULT now(),
    sort_keys text[],
    source_schema jsonb,
    config jsonb,
    source_relid oid,
    delta_table text,
    parquet_schema bytea,
    schema_hash bigint,
    partition_by text,
    source_relfilenode oid
);
CREATE TABLE lamina.segments (
    table_id bigint NOT NULL REFERENCES lamina.tables(id) ON DELETE CASCADE,
    ordinal integer NOT NULL,
    data bytea NOT NULL,
    byte_size bigint,
    row_count bigint,
    footer_len integer,
    schema_hash bigint,
    zone_map bytea,
    footer bytea,
    PRIMARY KEY (table_id, ordinal)
);
-- Parquet already compresses its payload. Avoid a second TOAST compression pass.
ALTER TABLE lamina.segments ALTER COLUMN data SET STORAGE EXTERNAL;
SELECT pg_catalog.pg_extension_config_dump('lamina.tables', '');
SELECT pg_catalog.pg_extension_config_dump('lamina.tables_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('lamina.segments', '');

CREATE TABLE lamina.parts (
    table_id bigint NOT NULL REFERENCES lamina.tables(id) ON DELETE CASCADE,
    part_id bigint NOT NULL,
    rel_path text NOT NULL,
    row_count bigint NOT NULL,
    byte_size bigint NOT NULL,
    granule_count integer NOT NULL,
    min_key bytea,
    max_key bytea,
    is_appended boolean NOT NULL DEFAULT false,
    partition_key text NOT NULL DEFAULT '',
    partition_is_null boolean NOT NULL DEFAULT false,
    PRIMARY KEY (table_id, part_id)
);
CREATE INDEX lamina_parts_table_part_key_idx
    ON lamina.parts (table_id, partition_is_null, partition_key, part_id);
SELECT pg_catalog.pg_extension_config_dump('lamina.parts', '');

CREATE TABLE lamina.sync_state (
    table_id bigint PRIMARY KEY REFERENCES lamina.tables(id) ON DELETE CASCADE,
    pending_inserts bigint NOT NULL DEFAULT 0,
    needs_rebuild boolean NOT NULL DEFAULT false,
    next_part_id bigint NOT NULL DEFAULT 0,
    dirty_since timestamptz,
    last_reconciled_at timestamptz,
    last_error text
);
SELECT pg_catalog.pg_extension_config_dump('lamina.sync_state', '');

CREATE FUNCTION lamina.convert_table(source regclass, destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'convert_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
CREATE FUNCTION lamina.query(sql text)
RETURNS SETOF jsonb AS 'MODULE_PATHNAME', 'query_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
CREATE FUNCTION lamina.profile_query(sql text)
RETURNS jsonb AS 'MODULE_PATHNAME', 'profile_query_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA lamina FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA lamina FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA lamina FROM PUBLIC;

CREATE FUNCTION lamina.convert_table_sorted(source regclass, destination text, sort_keys text[])
RETURNS bigint AS 'MODULE_PATHNAME', 'convert_table_sorted_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.convert_table_sorted(regclass, text, text[]) FROM PUBLIC;

CREATE FUNCTION lamina.append_table(source regclass, destination text, cleanup text DEFAULT 'drop')
RETURNS bigint AS 'MODULE_PATHNAME', 'append_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.append_table(regclass, text, text) FROM PUBLIC;

CREATE FUNCTION lamina.compact_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'compact_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.compact_table(text) FROM PUBLIC;

CREATE FUNCTION lamina.flush_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'flush_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.flush_table(text) FROM PUBLIC;

CREATE FUNCTION lamina.reconcile_table(destination text)
RETURNS bigint AS 'MODULE_PATHNAME', 'reconcile_table_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.reconcile_table(text) FROM PUBLIC;

CREATE FUNCTION lamina.reconcile_all()
RETURNS bigint AS 'MODULE_PATHNAME', 'reconcile_all_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.reconcile_all() FROM PUBLIC;

CREATE FUNCTION lamina._ingest_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_ingest_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._ingest_trigger() FROM PUBLIC;

CREATE FUNCTION lamina._before_delete_table_trigger()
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

CREATE TRIGGER _lamina_tables_before_cleanup
BEFORE DELETE ON lamina.tables
FOR EACH ROW EXECUTE FUNCTION lamina._before_delete_table_trigger();

CREATE FUNCTION lamina._cleanup_table_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_cleanup_table_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._cleanup_table_trigger() FROM PUBLIC;

CREATE TRIGGER _lamina_tables_cleanup
AFTER DELETE ON lamina.tables
FOR EACH ROW EXECUTE FUNCTION lamina._cleanup_table_trigger();

CREATE FUNCTION lamina._cleanup_tables_truncate_trigger()
RETURNS trigger AS 'MODULE_PATHNAME', '_cleanup_tables_truncate_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE SECURITY DEFINER
SET search_path = pg_catalog, lamina;
REVOKE ALL ON FUNCTION lamina._cleanup_tables_truncate_trigger() FROM PUBLIC;

CREATE TRIGGER _lamina_tables_truncate_cleanup
BEFORE TRUNCATE ON lamina.tables
FOR EACH STATEMENT EXECUTE FUNCTION lamina._cleanup_tables_truncate_trigger();

CREATE FUNCTION lamina._ensure_loaded()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_ensure_loaded_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._ensure_loaded() FROM PUBLIC;

CREATE EVENT TRIGGER _lamina_ensure_loaded
ON ddl_command_start
WHEN TAG IN ('DROP EXTENSION', 'DROP SCHEMA', 'DROP TABLE', 'DROP OWNED', 'ALTER TABLE')
EXECUTE FUNCTION lamina._ensure_loaded();

CREATE FUNCTION lamina._table_rewrite_trigger()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_table_rewrite_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._table_rewrite_trigger() FROM PUBLIC;

CREATE EVENT TRIGGER _lamina_table_rewrite
ON table_rewrite
EXECUTE FUNCTION lamina._table_rewrite_trigger();

CREATE FUNCTION lamina._ddl_command_end_trigger()
RETURNS event_trigger AS 'MODULE_PATHNAME', '_ddl_command_end_trigger_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina._ddl_command_end_trigger() FROM PUBLIC;

CREATE EVENT TRIGGER _lamina_ddl_command_end
ON ddl_command_end
WHEN TAG IN ('ALTER TABLE')
EXECUTE FUNCTION lamina._ddl_command_end_trigger();

CREATE FUNCTION lamina._invalidate_segment_meta_trigger()
RETURNS trigger AS $$
BEGIN
    IF NEW.schema_hash IS NOT DISTINCT FROM OLD.schema_hash
       AND NEW.zone_map IS NOT DISTINCT FROM OLD.zone_map
       AND NEW.footer IS NOT DISTINCT FROM OLD.footer THEN
        NEW.byte_size := NULL;
        NEW.row_count := NULL;
        NEW.footer_len := NULL;
        NEW.schema_hash := NULL;
        NEW.zone_map := NULL;
        NEW.footer := NULL;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
REVOKE ALL ON FUNCTION lamina._invalidate_segment_meta_trigger() FROM PUBLIC;

CREATE TRIGGER _lamina_segments_invalidate_meta
BEFORE UPDATE OF data ON lamina.segments
FOR EACH ROW EXECUTE FUNCTION lamina._invalidate_segment_meta_trigger();

CREATE FUNCTION lamina.ingest_parquet(
    path text,
    destination text,
    sort_keys text[] DEFAULT NULL,
    schema_table regclass DEFAULT NULL
)
RETURNS bigint AS 'MODULE_PATHNAME', 'ingest_parquet_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.ingest_parquet(text, text, text[], regclass) FROM PUBLIC;

CREATE FUNCTION lamina.explain(sql text)
RETURNS SETOF text AS 'MODULE_PATHNAME', 'explain_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.explain(text) FROM PUBLIC;

CREATE FUNCTION lamina.fdw_handler()
RETURNS fdw_handler AS 'MODULE_PATHNAME', 'fdw_handler_wrapper'
LANGUAGE c STRICT;
REVOKE ALL ON FUNCTION lamina.fdw_handler() FROM PUBLIC;

CREATE FUNCTION lamina.fdw_validator(text[], oid)
RETURNS void AS 'MODULE_PATHNAME', 'fdw_validator_wrapper'
LANGUAGE c STRICT;
REVOKE ALL ON FUNCTION lamina.fdw_validator(text[], oid) FROM PUBLIC;

CREATE FOREIGN DATA WRAPPER lamina_fdw
    HANDLER lamina.fdw_handler
    VALIDATOR lamina.fdw_validator;

CREATE SERVER lamina_server
    FOREIGN DATA WRAPPER lamina_fdw;

CREATE FUNCTION lamina.create_foreign_table(
    lamina_table text,
    foreign_table text DEFAULT NULL,
    schema_name text DEFAULT 'public'
)
RETURNS text AS 'MODULE_PATHNAME', 'create_foreign_table_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.create_foreign_table(text, text, text) FROM PUBLIC;

CREATE FUNCTION lamina.set_partition_by(table_name text, partition_expr text)
RETURNS bigint AS 'MODULE_PATHNAME', 'set_partition_by_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.set_partition_by(text, text) FROM PUBLIC;

CREATE FUNCTION lamina.list_partitions(table_name text)
RETURNS TABLE(partition_key text, part_count bigint, row_count bigint, byte_size bigint)
AS 'MODULE_PATHNAME', 'list_partitions_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.list_partitions(text) FROM PUBLIC;

CREATE FUNCTION lamina.drop_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'drop_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.drop_partition(text, text) FROM PUBLIC;

CREATE FUNCTION lamina.detach_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'detach_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.detach_partition(text, text) FROM PUBLIC;

CREATE FUNCTION lamina.truncate_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'truncate_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.truncate_partition(text, text) FROM PUBLIC;

CREATE FUNCTION lamina.compact_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'compact_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.compact_partition(text, text) FROM PUBLIC;

CREATE TABLE lamina.projections (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    table_id bigint NOT NULL REFERENCES lamina.tables(id) ON DELETE CASCADE,
    name text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('rollup', 'sorted')),
    query_sql text NOT NULL,
    sort_keys text[],
    row_count bigint NOT NULL DEFAULT 0,
    status text NOT NULL DEFAULT 'ready' CHECK (status IN ('ready', 'stale', 'invalid')),
    next_part_id bigint NOT NULL DEFAULT 0,
    proj_schema jsonb NOT NULL,
    rollup_spec jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    dialect text NOT NULL DEFAULT 'postgres' CHECK (dialect IN ('clickhouse', 'postgres')),
    UNIQUE (table_id, name)
);
CREATE INDEX lamina_projections_table_idx
    ON lamina.projections (table_id, status);
REVOKE ALL ON TABLE lamina.projections FROM PUBLIC;
REVOKE ALL ON SEQUENCE lamina.projections_id_seq FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('lamina.projections', '');
SELECT pg_catalog.pg_extension_config_dump('lamina.projections_id_seq', '');

CREATE TABLE lamina.projection_parts (
    projection_id bigint NOT NULL REFERENCES lamina.projections(id) ON DELETE CASCADE,
    part_id bigint NOT NULL,
    rel_path text NOT NULL,
    row_count bigint NOT NULL,
    byte_size bigint NOT NULL,
    granule_count integer NOT NULL,
    PRIMARY KEY (projection_id, part_id)
);
REVOKE ALL ON TABLE lamina.projection_parts FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('lamina.projection_parts', '');

CREATE FUNCTION lamina.create_projection(
    table_name text,
    projection_name text,
    query_sql text,
    sort_keys text[] DEFAULT NULL
)
RETURNS bigint AS 'MODULE_PATHNAME', 'create_projection_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.create_projection(text, text, text, text[]) FROM PUBLIC;

CREATE FUNCTION lamina.drop_projection(table_name text, projection_name text)
RETURNS bigint AS 'MODULE_PATHNAME', 'drop_projection_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.drop_projection(text, text) FROM PUBLIC;

CREATE FUNCTION lamina.list_projections(table_name text)
RETURNS TABLE(name text, kind text, query_sql text, sort_keys text[], row_count bigint, status text)
AS 'MODULE_PATHNAME', 'list_projections_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.list_projections(text) FROM PUBLIC;

CREATE FUNCTION lamina.refresh_projection(table_name text, projection_name text)
RETURNS bigint AS 'MODULE_PATHNAME', 'refresh_projection_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.refresh_projection(text, text) FROM PUBLIC;
