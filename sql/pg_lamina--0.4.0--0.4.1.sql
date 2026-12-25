-- 0.4.1: track parts created by lamina.append_table so a full rebuild from the
-- linked heap source does not silently discard appended rows.
ALTER TABLE lamina.parts ADD COLUMN IF NOT EXISTS is_appended boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION lamina.explain(sql text)
RETURNS SETOF text AS 'MODULE_PATHNAME', 'explain_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.explain(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.fdw_handler()
RETURNS fdw_handler AS 'MODULE_PATHNAME', 'fdw_handler_wrapper'
LANGUAGE c STRICT;
REVOKE ALL ON FUNCTION lamina.fdw_handler() FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.fdw_validator(text[], oid)
RETURNS void AS 'MODULE_PATHNAME', 'fdw_validator_wrapper'
LANGUAGE c STRICT;
REVOKE ALL ON FUNCTION lamina.fdw_validator(text[], oid) FROM PUBLIC;

CREATE FOREIGN DATA WRAPPER lamina_fdw
    HANDLER lamina.fdw_handler
    VALIDATOR lamina.fdw_validator;

CREATE SERVER IF NOT EXISTS lamina_server
    FOREIGN DATA WRAPPER lamina_fdw;

CREATE OR REPLACE FUNCTION lamina.create_foreign_table(
    lamina_table text,
    foreign_table text DEFAULT NULL,
    schema_name text DEFAULT 'public'
)
RETURNS text AS 'MODULE_PATHNAME', 'create_foreign_table_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.create_foreign_table(text, text, text) FROM PUBLIC;

-- 0.4.1: partitioning metadata and lifecycle functions.
ALTER TABLE lamina.tables ADD COLUMN IF NOT EXISTS partition_by text;
ALTER TABLE lamina.parts ADD COLUMN IF NOT EXISTS partition_key text NOT NULL DEFAULT '';
ALTER TABLE lamina.parts ADD COLUMN IF NOT EXISTS partition_is_null boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS lamina_parts_table_part_key_idx
    ON lamina.parts (table_id, partition_is_null, partition_key, part_id);

CREATE OR REPLACE FUNCTION lamina.set_partition_by(table_name text, partition_expr text)
RETURNS bigint AS 'MODULE_PATHNAME', 'set_partition_by_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.set_partition_by(text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.list_partitions(table_name text)
RETURNS TABLE(partition_key text, part_count bigint, row_count bigint, byte_size bigint)
AS 'MODULE_PATHNAME', 'list_partitions_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.list_partitions(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.drop_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'drop_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.drop_partition(text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.detach_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'detach_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.detach_partition(text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.truncate_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'truncate_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.truncate_partition(text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.compact_partition(table_name text, partition_key text)
RETURNS bigint AS 'MODULE_PATHNAME', 'compact_partition_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.compact_partition(text, text) FROM PUBLIC;

-- 0.4.1: incremental rollups / projections metadata and lifecycle functions.
CREATE TABLE IF NOT EXISTS lamina.projections (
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
ALTER TABLE lamina.projections
    ADD COLUMN IF NOT EXISTS dialect text NOT NULL DEFAULT 'postgres' CHECK (dialect IN ('clickhouse', 'postgres'));
CREATE INDEX IF NOT EXISTS lamina_projections_table_idx
    ON lamina.projections (table_id, status);
REVOKE ALL ON TABLE lamina.projections FROM PUBLIC;
REVOKE ALL ON SEQUENCE lamina.projections_id_seq FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('lamina.projections', '');
SELECT pg_catalog.pg_extension_config_dump('lamina.projections_id_seq', '');

CREATE TABLE IF NOT EXISTS lamina.projection_parts (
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

CREATE OR REPLACE FUNCTION lamina.create_projection(
    table_name text,
    projection_name text,
    query_sql text,
    sort_keys text[] DEFAULT NULL
)
RETURNS bigint AS 'MODULE_PATHNAME', 'create_projection_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.create_projection(text, text, text, text[]) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.drop_projection(table_name text, projection_name text)
RETURNS bigint AS 'MODULE_PATHNAME', 'drop_projection_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.drop_projection(text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.list_projections(table_name text)
RETURNS TABLE(name text, kind text, query_sql text, sort_keys text[], row_count bigint, status text)
AS 'MODULE_PATHNAME', 'list_projections_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.list_projections(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lamina.refresh_projection(table_name text, projection_name text)
RETURNS bigint AS 'MODULE_PATHNAME', 'refresh_projection_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.refresh_projection(text, text) FROM PUBLIC;
