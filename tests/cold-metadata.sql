\set ON_ERROR_STOP on

-- Persisted segment metadata (PS01/ZM01/footer), metadata fast path,
-- zone-map pruning, trigger invalidation, and MVCC/upgrade guarantees.
BEGIN;

-- 1. Verify persisted schema and segment metadata columns are populated across
--    convert_table, convert_table_sorted, append_table, compact_table, and flush_table.
CREATE TABLE cm_src (
    id integer,
    d date,
    ts timestamp,
    val bigint,
    f double precision,
    flag boolean,
    label text,
    all_null integer
);
INSERT INTO cm_src VALUES
    (10, '2026-01-01', '2026-01-01 01:02:03', 100, 1.5, true, 'alpha', NULL),
    (20, '2026-01-15', '2026-01-15 12:00:00', NULL, 2.5, false, 'zeta', NULL),
    (30, NULL, NULL, 300, NULL, NULL, NULL, NULL);

SELECT lamina.convert_table_sorted('cm_src', 'cm_tbl', ARRAY['id']);

DO $$
DECLARE
    tbl_rec record;
    seg_rec record;
    p jsonb;
    p_df jsonb;
BEGIN
    SELECT parquet_schema, schema_hash INTO tbl_rec FROM lamina.tables WHERE name = 'cm_tbl';
    ASSERT tbl_rec.parquet_schema IS NOT NULL, 'expected persisted parquet_schema';
    ASSERT tbl_rec.schema_hash IS NOT NULL, 'expected persisted schema_hash';

    SELECT byte_size, row_count, footer_len, schema_hash, zone_map, footer
    INTO seg_rec
    FROM lamina.segments
    WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_tbl') AND ordinal = 0;

    ASSERT seg_rec.byte_size > 0;
    ASSERT seg_rec.row_count = 3;
    ASSERT seg_rec.footer_len > 0;
    ASSERT seg_rec.schema_hash = tbl_rec.schema_hash;
    ASSERT seg_rec.zone_map IS NOT NULL;
    ASSERT seg_rec.footer IS NOT NULL;
    ASSERT octet_length(seg_rec.footer) = seg_rec.footer_len + 8;

    -- Metadata fast path must match DataFusion exactly with 0 read_requests.
    p := lamina.profile_query('SELECT COUNT(*) AS n, COUNT(val) AS cv, COUNT(all_null) AS cn, MIN(id) AS min_id, MAX(id) AS max_id, MIN(d) AS min_d, MAX(d) AS max_d, MIN(ts) AS min_ts, MAX(ts) AS max_ts, MIN(label) AS min_l, MAX(label) AS max_l, MIN(all_null) AS min_n, MAX(all_null) AS max_n FROM cm_tbl');
    ASSERT (p->>'read_requests')::bigint = 0, format('expected 0 read_requests: %s', p);

    SET LOCAL lamina.profile_execution = on;
    p_df := lamina.profile_query('SELECT COUNT(*) AS n, COUNT(val) AS cv, COUNT(all_null) AS cn, MIN(id) AS min_id, MAX(id) AS max_id, MIN(d) AS min_d, MAX(d) AS max_d, MIN(ts) AS min_ts, MAX(ts) AS max_ts, MIN(label) AS min_l, MAX(label) AS max_l, MIN(all_null) AS min_n, MAX(all_null) AS max_n FROM cm_tbl');
    RESET lamina.profile_execution;

    ASSERT p->'rows' = p_df->'rows', format('fast path mismatch: %s vs %s', p->'rows', p_df->'rows');
    ASSERT (p->'rows'->0->>'n')::bigint = 3;
    ASSERT (p->'rows'->0->>'cv')::bigint = 2;
    ASSERT (p->'rows'->0->>'cn')::bigint = 0;
    ASSERT (p->'rows'->0->>'min_id')::int = 10;
    ASSERT (p->'rows'->0->>'max_id')::int = 30;
    ASSERT p->'rows'->0->>'min_d' = '2026-01-01';
    ASSERT p->'rows'->0->>'max_d' = '2026-01-15';
    ASSERT p->'rows'->0->>'min_l' = 'alpha';
    ASSERT p->'rows'->0->>'max_l' = 'zeta';
END $$;

-- 2. Verify append_table, flush_table, and compact_table preserve matching metadata.
CREATE TABLE cm_stg (LIKE cm_src);
INSERT INTO cm_stg VALUES (5, '2025-12-31', '2025-12-31 23:59:59', 50, 0.5, true, 'aaa', NULL);
SELECT lamina.append_table('cm_stg', 'cm_tbl');

INSERT INTO cm_src VALUES (40, '2026-02-01', '2026-02-01 00:00:00', 400, 4.5, false, 'zzz', NULL);
SELECT lamina.flush_table('cm_tbl');

DO $$
DECLARE
    p jsonb;
    null_meta bigint;
BEGIN
    SELECT count(*) INTO null_meta
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id
    WHERE t.name = 'cm_tbl' AND (s.zone_map IS NULL OR s.footer IS NULL OR s.schema_hash IS DISTINCT FROM t.schema_hash);
    ASSERT null_meta = 0, 'expected all appended/flushed segments to carry matching metadata';

    p := lamina.profile_query('SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi, MIN(d) AS d0, MAX(d) AS d1 FROM cm_tbl');
    ASSERT (p->>'read_requests')::bigint = 0;
    ASSERT p->'rows' = '[{"n":5,"lo":5,"hi":40,"d0":"2025-12-31","d1":"2026-02-01"}]'::jsonb, p::text;
END $$;

SELECT lamina.compact_table('cm_tbl');

DO $$
DECLARE
    p jsonb;
BEGIN
    p := lamina.profile_query('SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi FROM cm_tbl');
    ASSERT (p->>'read_requests')::bigint = 0;
    ASSERT p->'rows' = '[{"n":5,"lo":5,"hi":40}]'::jsonb, p::text;
END $$;

-- 3. Verify BEFORE UPDATE OF data trigger invalidates stale metadata without breaking
--    ordinal-only updates, and MVCC SAVEPOINT/ROLLBACK restores exact results.
CREATE TABLE cm_other AS SELECT 'replaced'::text AS other_col;
SELECT lamina.convert_table('cm_other', 'cm_other_tbl');

SAVEPOINT before_manual_update;
UPDATE lamina.segments
SET data = (SELECT data FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_other_tbl') AND ordinal = 0)
WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_tbl') AND ordinal = 0;

DO $$
DECLARE
    cleared boolean;
BEGIN
    SELECT zone_map IS NULL AND footer IS NULL AND schema_hash IS NULL AND row_count IS NULL
    INTO cleared
    FROM lamina.segments
    WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_tbl') AND ordinal = 0;
    ASSERT cleared, 'manual UPDATE OF data must clear stale segment metadata';

    ASSERT (SELECT q->>'other_col' FROM lamina.query('SELECT other_col FROM cm_tbl') q) = 'replaced';
END $$;
ROLLBACK TO before_manual_update;

DO $$
DECLARE
    p jsonb;
BEGIN
    p := lamina.profile_query('SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi FROM cm_tbl');
    ASSERT (p->>'read_requests')::bigint = 0;
    ASSERT p->'rows' = '[{"n":5,"lo":5,"hi":40}]'::jsonb, p::text;
END $$;

-- 4. Verify zone-map pruning skips non-matching segments before opening their footers.
CREATE TABLE cm_prune_src AS
SELECT i::integer AS k, (date '2026-01-01' + (i % 365)) AS d, 'row_' || i::text AS payload
FROM generate_series(1, 300000) i;
SELECT lamina.convert_table_sorted('cm_prune_src', 'cm_prune', ARRAY['k']);

DO $$
DECLARE
    p jsonb;
BEGIN
    -- 300k rows sorted by k -> 3 segments: [1..131072], [131073..262144], [262145..300000].
    -- Reset metadata cache so we verify only the single matching segment's footer is loaded
    -- even with default-on encoded_counts and integer_prepass.
    PERFORM set_config('lamina.metadata_cache_mb', '16', true);
    p := lamina.profile_query('SELECT k, payload FROM cm_prune WHERE k = 290000');
    ASSERT p->'rows' = '[{"k":290000,"payload":"row_290000"}]'::jsonb, p::text;
    ASSERT (p->>'read_requests')::bigint <= 4, format('expected pruned scan <= 4 read_requests, got %s', p);
    ASSERT (p->'cache_usage'->>'metadata_entries')::int = 1, format('expected only 1 footer loaded for pruned scan, got %s', p);
END $$;

-- 5. Verify 0.2.0 -> 0.3.0 upgrade exposes new columns, trigger, and direct ingest functions.
SAVEPOINT before_upgrade_check;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.2.0';
CREATE TABLE cm_legacy_src AS SELECT 1::bigint AS id, 'legacy'::text AS label;
SELECT lamina.convert_table('cm_legacy_src', 'cm_legacy');
ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';

DO $$
DECLARE
    fn_oid oid;
BEGIN
    FOREACH fn_oid IN ARRAY ARRAY[
        to_regprocedure('lamina.ingest_parquet(text,text,text[],regclass)'),
        to_regprocedure('lamina.ingest_csv(text,text,text[],regclass,boolean,text)'),
        to_regprocedure('lamina.ingest_tsv(text,text,text[],regclass,boolean)')
    ] LOOP
        ASSERT fn_oid IS NOT NULL, 'missing direct ingest function after upgrade';
        ASSERT NOT has_function_privilege('public', fn_oid, 'EXECUTE');
    END LOOP;

    -- Legacy segment has NULL metadata and still queries cleanly.
    ASSERT (SELECT zone_map IS NULL FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_legacy') AND ordinal = 0);
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT COUNT(*) AS n FROM cm_legacy') q) = '1';

    -- Compaction backfills full v0.3.0 metadata on upgraded legacy tables.
    PERFORM lamina.compact_table('cm_legacy');
    ASSERT (SELECT zone_map IS NOT NULL AND footer IS NOT NULL AND schema_hash IS NOT NULL
            FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'cm_legacy') AND ordinal = 0);
    ASSERT (lamina.profile_query('SELECT COUNT(*) AS n FROM cm_legacy')->>'read_requests')::bigint = 0;
END $$;
ROLLBACK TO before_upgrade_check;

ROLLBACK;
SELECT 'cold metadata tests passed' AS result;
