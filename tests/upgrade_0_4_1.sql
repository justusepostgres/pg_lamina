\set ON_ERROR_STOP on

-- Verify the 0.4.0 -> 0.4.1 upgrade adds lamina.parts.is_appended and that
-- parts written before the upgrade default to "not appended".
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
END $$;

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
END $$;

-- Fresh 0.4.1 install and upgraded 0.4.1 must expose the same lamina.tables, lamina.parts,
-- lamina.projections, and lamina.projection_parts shapes.
CREATE TEMP TABLE upgraded_table_cols AS
SELECT attname, format_type(atttypid, atttypmod) AS typ, attnotnull
FROM pg_catalog.pg_attribute
WHERE attrelid = 'lamina.tables'::regclass AND attnum > 0 AND NOT attisdropped;

CREATE TEMP TABLE upgraded_cols AS
SELECT attname, format_type(atttypid, atttypmod) AS typ, attnotnull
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
        (SELECT attname, format_type(atttypid, atttypmod), attnotnull
         FROM pg_catalog.pg_attribute
         WHERE attrelid = 'lamina.parts'::regclass AND attnum > 0 AND NOT attisdropped)
        EXCEPT
        (SELECT attname, typ, attnotnull FROM upgraded_cols)
    ), 'fresh 0.4.1 lamina.parts differs from upgraded 0.4.0 -> 0.4.1';
    ASSERT (SELECT count(*) FROM upgraded_cols) = (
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
END $$;

\echo '0.4.0 -> 0.4.1 upgrade test passed'
