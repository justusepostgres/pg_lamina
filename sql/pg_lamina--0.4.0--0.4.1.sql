-- 0.4.1: track parts created by lamina.append_table so a full rebuild from the
-- linked heap source does not silently discard appended rows.
ALTER TABLE lamina.parts ADD COLUMN IF NOT EXISTS is_appended boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION lamina.explain(sql text)
RETURNS SETOF text AS 'MODULE_PATHNAME', 'explain_wrapper'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.explain(text) FROM PUBLIC;
