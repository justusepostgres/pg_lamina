\set ON_ERROR_STOP on

-- Verify the 0.4.0 -> 0.4.1 upgrade adds lamina.parts.is_appended,
-- lamina.tables.source_relfilenode (backfilled from pg_class), and the
-- table_rewrite / ALTER TABLE ddl_command_end event triggers.
DROP EXTENSION IF EXISTS pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.4.0';

DO $$
DECLARE
    fn text;
BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.4.0';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attname = 'is_appended' AND NOT attisdropped
    );
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attname = 'source_relfilenode' AND NOT attisdropped
    );
END $$;

CREATE TABLE public.upg_src (id int, val text);
INSERT INTO public.upg_src VALUES (1, 'alpha'), (2, 'beta');
SELECT lamina.convert_table('public.upg_src', 'upg_dst');

ALTER EXTENSION pg_lamina UPDATE TO '0.4.1';

DO $$
DECLARE
    fn text;
BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.4.1';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attname = 'is_appended'
          AND atttypid = 'boolean'::regtype AND attnotnull AND NOT attisdropped
    );
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_foreign_data_wrapper WHERE fdwname = 'lamina_fdw'
    ), 'upgraded 0.4.1 missing lamina_fdw';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_foreign_server WHERE srvname = 'lamina_server'
    ), 'upgraded 0.4.1 missing lamina_server';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_proc p
        JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'lamina' AND p.proname = 'create_foreign_table'
    ), 'upgraded 0.4.1 missing lamina.create_foreign_table';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attname = 'partition_by'
          AND atttypid = 'text'::regtype AND NOT attnotnull AND NOT attisdropped
    ), 'upgraded 0.4.1 missing lamina.tables.partition_by';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attname = 'partition_key'
          AND atttypid = 'text'::regtype AND attnotnull AND NOT attisdropped
    ), 'upgraded 0.4.1 missing lamina.parts.partition_key';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attname = 'partition_is_null'
          AND atttypid = 'boolean'::regtype AND attnotnull AND NOT attisdropped
    ), 'upgraded 0.4.1 missing lamina.parts.partition_is_null';
    FOR fn IN SELECT unnest(ARRAY[
        'set_partition_by',
        'list_partitions',
        'drop_partition',
        'detach_partition',
        'truncate_partition',
        'compact_partition',
        'create_projection',
        'drop_projection',
        'list_projections',
        'refresh_projection'
    ]) LOOP
        ASSERT EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'lamina' AND p.proname = fn
        ), format('upgraded 0.4.1 missing lamina.%s', fn);
    END LOOP;
    ASSERT to_regclass('lamina.projections') IS NOT NULL, 'upgraded 0.4.1 missing lamina.projections';
    ASSERT to_regclass('lamina.projection_parts') IS NOT NULL, 'upgraded 0.4.1 missing lamina.projection_parts';
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attname = 'source_relfilenode'
          AND atttypid = 'oid'::regtype AND NOT attisdropped
    );
    ASSERT (
        SELECT source_relfilenode IS NOT NULL
        FROM lamina.tables WHERE name = 'upg_dst'
    ), '0.4.0 -> 0.4.1 upgrade should backfill source_relfilenode';
END $$;

-- Post-upgrade schema-preserving heap rewrite must invalidate sync_state and reconcile cleanly.
ALTER TABLE public.upg_src ALTER COLUMN val TYPE text USING upper(val);
DO $$ BEGIN
    ASSERT (
        SELECT s.needs_rebuild AND s.dirty_since IS NOT NULL
        FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id
        WHERE t.name = 'upg_dst'
    ), 'upgraded 0.4.1 event trigger must mark needs_rebuild = true on ALTER TABLE rewrite';
END $$;
SELECT lamina.reconcile_table('upg_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM upg_dst ORDER BY id') q
    ) = ARRAY['1:ALPHA', '2:BETA'], 'post-upgrade rewrite query returned stale data';
END $$;

DELETE FROM lamina.tables WHERE name = 'upg_dst';
DROP TABLE public.upg_src;

-- Fresh 0.4.1 install and upgraded 0.4.1 must expose identical lamina.tables, lamina.parts,
-- lamina.projections, lamina.projection_parts, and pg_event_trigger shapes.
CREATE TEMP TABLE upgraded_table_cols AS
SELECT attnum, attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_cols AS
SELECT attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_part_cols AS
SELECT attnum, attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_proj_cols AS
SELECT attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.projections'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_proj_parts_cols AS
SELECT attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.projection_parts'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_evt_trigs AS
SELECT evtname, evtevent, evtenabled, evttags, evtfoid::regprocedure::text AS proc
FROM pg_catalog.pg_event_trigger
WHERE evtname IN ('_lamina_ensure_loaded', '_lamina_table_rewrite', '_lamina_ddl_command_end');

DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.4.1';

DO $$
DECLARE
    fn text;
BEGIN
    ASSERT NOT EXISTS (
        (SELECT attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attname, typ, attnotnull FROM upgraded_table_cols)
    ), 'fresh 0.4.1 lamina.tables differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_table_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped
    );
    ASSERT NOT EXISTS (
        (SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attnum, attname, typ, attnotnull FROM upgraded_part_cols)
    ), 'fresh 0.4.1 lamina.parts differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_part_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped
    );
    ASSERT NOT EXISTS (
        (SELECT attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.projections'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attname, typ, attnotnull FROM upgraded_proj_cols)
    ), 'fresh 0.4.1 lamina.projections differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_proj_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.projections'::regclass AND attnum > 0 AND NOT attisdropped
    );
    ASSERT NOT EXISTS (
        (SELECT attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.projection_parts'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attname, typ, attnotnull FROM upgraded_proj_parts_cols)
    ), 'fresh 0.4.1 lamina.projection_parts differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_proj_parts_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.projection_parts'::regclass AND attnum > 0 AND NOT attisdropped
    );

    ASSERT NOT EXISTS (
        (SELECT attnum, attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attnum, attname, typ, attnotnull FROM upgraded_table_cols)
    ), 'fresh 0.4.1 lamina.tables differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_table_cols) = (
        SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped
    );

    ASSERT (SELECT count(*) FROM upgraded_evt_trigs) = 3,
        'upgraded 0.4.1 missing expected pg_event_trigger rows';
    ASSERT NOT EXISTS (
        (SELECT evtname, evtevent, evtenabled, evttags, evtfoid::regprocedure::text
         FROM pg_catalog.pg_event_trigger
         WHERE evtname IN ('_lamina_ensure_loaded', '_lamina_table_rewrite', '_lamina_ddl_command_end'))
        EXCEPT
        (SELECT evtname, evtevent, evtenabled, evttags, proc FROM upgraded_evt_trigs)
    ), 'fresh 0.4.1 pg_event_trigger differs from upgraded 0.4.0 -> 0.4.1';
END $$;

\echo '0.4.0 -> 0.4.1 upgrade test passed'
