\set ON_ERROR_STOP on

-- Verify the 0.3.1 -> 0.4.0 -> 0.4.1 upgrade path:
-- 1) Pre-existing format_version = 1 catalog rows survive the upgrade cleanly.
-- 2) User-facing entrypoints return explicit Format v1 diagnostics instead of generic "not found".
-- 3) OLTP triggers on upgraded v1 source heaps warn without failing writes, and reconcile_all() succeeds.
-- 4) DELETE FROM lamina.tables cascades lamina.segments, drops legacy _lamina_ingest_<id> triggers,
--    and allows clean re-conversion to Format v2.
-- 5) Final 0.4.1 catalog schema and event triggers match a fresh 0.4.1 install.

DROP EXTENSION IF EXISTS pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.3.1';

DO $$ BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.3.1';
    ASSERT to_regclass('lamina.segments') IS NOT NULL, '0.3.1 must create lamina.segments';
    ASSERT to_regclass('lamina.parts') IS NULL, '0.3.1 must not have lamina.parts';
    ASSERT to_regclass('lamina.sync_state') IS NULL, '0.3.1 must not have lamina.sync_state';
END $$;

CREATE TABLE public.v1_heap_src (id int, val text);
INSERT INTO public.v1_heap_src VALUES (1, 'one'), (2, 'two');

DO $$
DECLARE
    v_tid bigint;
    v_pq_tid bigint;
BEGIN
    INSERT INTO lamina.tables (name, source_name, row_count, format_version, source_relid)
    VALUES ('legacy_v1_tbl', 'public.v1_heap_src', 2, 1, 'public.v1_heap_src'::regclass)
    RETURNING id INTO v_tid;

    INSERT INTO lamina.segments (table_id, ordinal, data, byte_size, row_count)
    VALUES (v_tid, 0, '\x00'::bytea, 1, 2);

    EXECUTE format(
        'CREATE TRIGGER _lamina_ingest_%s AFTER INSERT ON public.v1_heap_src REFERENCING NEW TABLE AS _lamina_new FOR EACH STATEMENT EXECUTE FUNCTION lamina._ingest_trigger(%L)',
        v_tid,
        v_tid::text
    );

    INSERT INTO lamina.tables (name, source_name, row_count, format_version, source_relid)
    VALUES ('legacy_v1_parquet', 'parquet:/tmp/legacy_v1.parquet', 5, 1, NULL)
    RETURNING id INTO v_pq_tid;

    INSERT INTO lamina.segments (table_id, ordinal, data, byte_size, row_count)
    VALUES (v_pq_tid, 0, '\x01'::bytea, 1, 5);
END $$;

ALTER EXTENSION pg_lamina UPDATE TO '0.4.0';

DO $$ BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.4.0';
    ASSERT to_regclass('lamina.parts') IS NOT NULL, '0.4.0 must create lamina.parts';
    ASSERT to_regclass('lamina.sync_state') IS NOT NULL, '0.4.0 must create lamina.sync_state';
    ASSERT (SELECT format_version FROM lamina.tables WHERE name = 'legacy_v1_tbl') = 1;
    ASSERT (SELECT format_version FROM lamina.tables WHERE name = 'legacy_v1_parquet') = 1;
    ASSERT to_regprocedure('lamina.ingest_csv(text,text,text[],regclass,boolean,text)') IS NULL;
    ASSERT to_regprocedure('lamina.ingest_tsv(text,text,text[],regclass,boolean)') IS NULL;
    ASSERT to_regprocedure('lamina.attach_staging_table(regclass,text)') IS NULL;
    ASSERT to_regprocedure('lamina.detach_staging_table(regclass,text)') IS NULL;
END $$;

ALTER EXTENSION pg_lamina UPDATE TO '0.4.1';

DO $$ BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.4.1';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attname = 'is_appended' AND NOT attisdropped
    );
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attname = 'source_relfilenode' AND NOT attisdropped
    );
    ASSERT (
        SELECT format_version = 1 AND source_relfilenode IS NULL
        FROM lamina.tables WHERE name = 'legacy_v1_tbl'
    );
END $$;

-- All user-facing operations on format_version = 1 tables must emit explicit Format v1 diagnostics.
DO $$
DECLARE
    v_err text;
BEGIN
    BEGIN
        PERFORM * FROM lamina.query('SELECT count(*) FROM legacy_v1_tbl');
        RAISE EXCEPTION 'expected lamina.query on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.query v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.profile_query('SELECT count(*) FROM legacy_v1_tbl');
        RAISE EXCEPTION 'expected lamina.profile_query on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.profile_query v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM * FROM lamina.query('SELECT count(*) FROM legacy_v1_parquet');
        RAISE EXCEPTION 'expected lamina.query on parquet v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected parquet v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.append_table('public.v1_heap_src'::regclass, 'legacy_v1_tbl', 'keep');
        RAISE EXCEPTION 'expected lamina.append_table on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.append_table v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.reconcile_table('legacy_v1_tbl');
        RAISE EXCEPTION 'expected lamina.reconcile_table on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.reconcile_table v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.flush_table('legacy_v1_tbl');
        RAISE EXCEPTION 'expected lamina.flush_table on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.flush_table v1 error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.compact_table('legacy_v1_tbl');
        RAISE EXCEPTION 'expected lamina.compact_table on v1 table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('Format v1' in v_err) = 0 OR position('0.4.0' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected lamina.compact_table v1 error: %', v_err;
        END IF;
    END;

    -- Nonexistent tables must still report "not found".
    BEGIN
        PERFORM * FROM lamina.query('SELECT count(*) FROM nonexistent_v1_check');
        RAISE EXCEPTION 'expected query on nonexistent table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('not found' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected nonexistent table error: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.reconcile_table('nonexistent_v1_check');
        RAISE EXCEPTION 'expected reconcile_table on nonexistent table to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('not found' in v_err) = 0 THEN
            RAISE EXCEPTION 'unexpected nonexistent reconcile error: %', v_err;
        END IF;
    END;
END $$;

-- OLTP insert on legacy source heap must warn without breaking production writes.
INSERT INTO public.v1_heap_src VALUES (3, 'three');

-- reconcile_all() must skip v1 tables cleanly and return 0.
DO $$ BEGIN
    ASSERT (SELECT lamina.reconcile_all()) = 0, 'reconcile_all() should skip format_version = 1 tables';
END $$;

-- Deleting v1 rows must cascade lamina.segments and drop legacy _lamina_ingest_<id> triggers.
DELETE FROM lamina.tables WHERE name IN ('legacy_v1_tbl', 'legacy_v1_parquet');

DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.segments) = 0, 'lamina.segments should cascade on DELETE FROM lamina.tables';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
        WHERE tgrelid = 'public.v1_heap_src'::regclass AND tgname LIKE '_lamina_%'
    ), 'legacy _lamina_ingest_* trigger should be dropped when deleting v1 row';
END $$;

-- Re-converting the heap table creates a valid Format v2 table.
SELECT lamina.convert_table('public.v1_heap_src'::regclass, 'legacy_v1_tbl');
DO $$ BEGIN
    ASSERT (SELECT format_version FROM lamina.tables WHERE name = 'legacy_v1_tbl') = 2;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM legacy_v1_tbl') q) = '3';
END $$;

DELETE FROM lamina.tables WHERE name = 'legacy_v1_tbl';
DROP TABLE public.v1_heap_src;

-- Fresh 0.4.1 install and 0.3.1 -> 0.4.0 -> 0.4.1 upgraded catalog schemas must match.
CREATE TEMP TABLE u031_part_cols AS
SELECT attnum, attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE u031_table_cols AS
SELECT attnum, attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE u031_sync_cols AS
SELECT attnum, attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.sync_state'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE u031_evt_trigs AS
SELECT evtname, evtevent, evtenabled, evttags, evtfoid::regprocedure::text AS proc
FROM pg_catalog.pg_event_trigger
WHERE evtname IN ('_lamina_ensure_loaded', '_lamina_table_rewrite', '_lamina_ddl_command_end');

DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.4.1';

DO $$ BEGIN
    ASSERT NOT EXISTS (
        (SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attnum, attname, typ, attnotnull FROM u031_part_cols)
    ), 'fresh 0.4.1 lamina.parts differs from 0.3.1 -> 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM u031_part_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped
    );

    ASSERT NOT EXISTS (
        (SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attnum, attname, typ, attnotnull FROM u031_table_cols)
    ), 'fresh 0.4.1 lamina.tables differs from 0.3.1 -> 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM u031_table_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped
    );

    ASSERT NOT EXISTS (
        (SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.sync_state'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attnum, attname, typ, attnotnull FROM u031_sync_cols)
    ), 'fresh 0.4.1 lamina.sync_state differs from 0.3.1 -> 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM u031_sync_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.sync_state'::regclass AND attnum > 0 AND NOT attisdropped
    );

    ASSERT (SELECT count(*) FROM u031_evt_trigs) = 3;
    ASSERT NOT EXISTS (
        (SELECT evtname, evtevent, evtenabled, evttags, evtfoid::regprocedure::text
         FROM pg_catalog.pg_event_trigger
         WHERE evtname IN ('_lamina_ensure_loaded', '_lamina_table_rewrite', '_lamina_ddl_command_end'))
        EXCEPT
        (SELECT evtname, evtevent, evtenabled, evttags, proc FROM u031_evt_trigs)
    ), 'fresh 0.4.1 pg_event_trigger differs from 0.3.1 -> 0.4.0 -> 0.4.1';
END $$;

\echo '0.3.1 -> 0.4.0 -> 0.4.1 upgrade test passed'
