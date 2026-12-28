ALTER TABLE lamina.tables
    ADD COLUMN sort_keys text[],
    ADD COLUMN source_schema jsonb,
    ADD COLUMN config jsonb,
    ADD COLUMN source_relid oid,
    ADD COLUMN delta_table text,
    ADD COLUMN parquet_schema bytea,
    ADD COLUMN schema_hash bigint;

ALTER TABLE lamina.segments
    ADD COLUMN byte_size bigint,
    ADD COLUMN row_count bigint,
    ADD COLUMN footer_len integer,
    ADD COLUMN schema_hash bigint,
    ADD COLUMN zone_map bytea,
    ADD COLUMN footer bytea;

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

CREATE FUNCTION lamina.ingest_csv(
    path text,
    destination text,
    sort_keys text[] DEFAULT NULL,
    schema_table regclass DEFAULT NULL,
    has_header boolean DEFAULT true,
    delimiter text DEFAULT ','
)
RETURNS bigint AS 'MODULE_PATHNAME', 'ingest_csv_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.ingest_csv(text, text, text[], regclass, boolean, text) FROM PUBLIC;

CREATE FUNCTION lamina.ingest_tsv(
    path text,
    destination text,
    sort_keys text[] DEFAULT NULL,
    schema_table regclass DEFAULT NULL,
    has_header boolean DEFAULT false
)
RETURNS bigint AS 'MODULE_PATHNAME', 'ingest_tsv_wrapper'
LANGUAGE c VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lamina.ingest_tsv(text, text, text[], regclass, boolean) FROM PUBLIC;
