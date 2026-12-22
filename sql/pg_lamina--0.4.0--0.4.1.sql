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
