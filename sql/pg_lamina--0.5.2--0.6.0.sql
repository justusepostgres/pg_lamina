-- Upgrade pg_lamina from 0.5.2 to 0.6.0:
-- Remove legacy Format v1 catalog scaffolding (lamina.segments, format_version,
-- parquet_schema, schema_hash) so only the native columnar storage format remains.

DO $$
DECLARE
    legacy_names text;
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass
          AND attname = 'format_version'
          AND NOT attisdropped
    ) THEN
        SELECT string_agg(t.name, ', ' ORDER BY t.name)
        INTO legacy_names
        FROM lamina.tables t
        WHERE t.format_version = 1
          AND (
              (to_regclass('lamina.segments') IS NOT NULL
               AND EXISTS (SELECT 1 FROM lamina.segments s WHERE s.table_id = t.id))
              OR (t.source_schema IS NULL
                  AND NOT EXISTS (SELECT 1 FROM lamina.parts p WHERE p.table_id = t.id))
          );

        IF legacy_names IS NOT NULL THEN
            RAISE EXCEPTION
                'cannot upgrade pg_lamina to 0.6.0 while legacy Format v1 table(s) exist in lamina.tables: %; delete them first (DELETE FROM lamina.tables WHERE format_version = 1;) and re-convert or re-ingest after upgrading',
                legacy_names;
        END IF;
    END IF;
END $$;

DROP TABLE IF EXISTS lamina.segments;
DROP FUNCTION IF EXISTS lamina._invalidate_segment_meta_trigger();

ALTER TABLE lamina.tables DROP COLUMN IF EXISTS format_version;
ALTER TABLE lamina.tables DROP COLUMN IF EXISTS parquet_schema;
ALTER TABLE lamina.tables DROP COLUMN IF EXISTS schema_hash;
