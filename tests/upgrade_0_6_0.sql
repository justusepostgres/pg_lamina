\set ON_ERROR_STOP on

-- Verify the 0.5.2 -> 0.6.0 upgrade:
-- 1) Rejects upgrading while legacy format_version = 1 rows still exist in lamina.tables.
-- 2) Once legacy v1 rows are deleted, drops lamina.segments, _invalidate_segment_meta_trigger,
--    and lamina.tables.{format_version,parquet_schema,schema_hash}.
-- 3) Preserves existing native columnar tables, queries, and OLTP heap reconciliation.

DROP EXTENSION IF EXISTS pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.5.2';

CREATE TABLE public.upg060_src (id integer, label text, amount double precision);
INSERT INTO public.upg060_src VALUES
    (1, 'alpha', 10.5),
    (2, 'beta', 20.0),
    (3, 'gamma', 30.5);

SELECT lamina.convert_table_sorted('public.upg060_src', 'upg060_tbl', ARRAY['id']);
-- Faithfully match what the 0.5.2 binary persisted before the 0.6.0 library was installed.
UPDATE lamina.tables SET format_version = 2 WHERE name = 'upg060_tbl';

-- Simulate a leftover legacy Format v1 catalog entry from an earlier 0.3.x upgrade.
DO $$
DECLARE
    v1_id bigint;
BEGIN
    ASSERT to_regclass('lamina.segments') IS NOT NULL, '0.5.2 should still have lamina.segments';
    INSERT INTO lamina.tables (name, source_name, row_count, format_version)
    VALUES ('legacy_v1_leftover', 'public.old_src', 5, 1)
    RETURNING id INTO v1_id;
    INSERT INTO lamina.segments (table_id, ordinal, data, byte_size, row_count)
    VALUES (v1_id, 0, '\x50415231'::bytea, 4, 5);
END $$;

-- Upgrading while legacy v1 rows exist must fail with an actionable error.
DO $$
DECLARE
    err text;
BEGIN
    BEGIN
        ALTER EXTENSION pg_lamina UPDATE TO '0.6.0';
        RAISE EXCEPTION 'upgrade to 0.6.0 should have been rejected while legacy v1 rows exist';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS err = MESSAGE_TEXT;
        ASSERT err LIKE '%legacy_v1_leftover%', format('unexpected upgrade error: %s', err);
        ASSERT err LIKE '%DELETE FROM lamina.tables WHERE format_version = 1%',
            format('missing cleanup guidance: %s', err);
    END;
END $$;

-- Clean up the legacy v1 row and upgrade cleanly to 0.6.0.
DELETE FROM lamina.tables WHERE format_version = 1;
ALTER EXTENSION pg_lamina UPDATE TO '0.6.0';

DO $$
DECLARE
    col text;
    got_cnt bigint;
    got_sum double precision;
BEGIN
    ASSERT (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_lamina') = '0.6.0';
    ASSERT to_regclass('lamina.segments') IS NULL, 'lamina.segments should be dropped in 0.6.0';
    ASSERT pg_catalog.to_regprocedure('lamina._invalidate_segment_meta_trigger()') IS NULL,
        'lamina._invalidate_segment_meta_trigger() should be dropped in 0.6.0';

    FOREACH col IN ARRAY ARRAY['format_version', 'parquet_schema', 'schema_hash'] LOOP
        ASSERT NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_attribute
            WHERE attrelid = 'lamina.tables'::regclass
              AND attname = col
              AND NOT attisdropped
        ), format('lamina.tables.%s should be dropped in 0.6.0', col);
    END LOOP;

    SELECT (q->>'n')::bigint, (q->>'s')::double precision
    INTO got_cnt, got_sum
    FROM lamina.query('SELECT count(*) AS n, sum(amount) AS s FROM upg060_tbl') AS q;
    ASSERT got_cnt = 3 AND abs(got_sum - 61.0) < 1e-6,
        format('pre-upgrade table query mismatch: cnt=%s sum=%s', got_cnt, got_sum);
END $$;

-- Post-upgrade OLTP writes and reconciliation must work cleanly on the upgraded table.
INSERT INTO public.upg060_src VALUES (4, 'delta', 40.0);
UPDATE public.upg060_src SET amount = 15.5 WHERE id = 1;
SELECT lamina.reconcile_table('upg060_tbl');

DO $$
DECLARE
    got_cnt bigint;
    got_sum double precision;
BEGIN
    SELECT (q->>'n')::bigint, (q->>'s')::double precision
    INTO got_cnt, got_sum
    FROM lamina.query('SELECT count(*) AS n, sum(amount) AS s FROM upg060_tbl') AS q;
    ASSERT got_cnt = 4 AND abs(got_sum - 106.0) < 1e-6,
        format('post-upgrade reconcile mismatch: cnt=%s sum=%s', got_cnt, got_sum);
END $$;

-- Fresh conversion in 0.6.0 also works cleanly without format_version.
CREATE TABLE public.upg060_fresh (k int, v text);
INSERT INTO public.upg060_fresh VALUES (10, 'ok');
SELECT lamina.convert_table('public.upg060_fresh', 'upg060_fresh_tbl');
DO $$
BEGIN
    ASSERT (
        SELECT (q->>'n')::bigint
        FROM lamina.query('SELECT count(*) AS n FROM upg060_fresh_tbl') AS q
    ) = 1;
END $$;
