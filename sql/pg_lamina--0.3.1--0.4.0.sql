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
