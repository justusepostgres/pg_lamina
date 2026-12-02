\set ON_ERROR_STOP on
LOAD 'pg_lamina';

-- 1. Heap preservation, zero double-counting, buffer/flush lifecycle, and F9/F10 profiling.
BEGIN;
CREATE TABLE hyb_src (
    id bigint NOT NULL,
    grp integer,
    code char(4),
    url varchar(128),
    d date,
    ts timestamp,
    val double precision
);
INSERT INTO hyb_src VALUES
    (1, 10, 'AA  ', 'https://alpha.example/1', '2026-01-01', '2026-01-01 01:02:03.123456', 1.5),
    (2, 10, 'BB  ', 'https://beta.example/2',  '2026-01-02', '2026-01-02 04:05:06.654321', NULL),
    (3, 20, NULL,   'https://alpha.example/3', NULL,         NULL,                        'NaN');

SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SET LOCAL lamina.byte_length_columns = '{"domain":"domain_bytes"}';
SET LOCAL lamina.frequency_column = 'domain';
SET LOCAL lamina.integer_frequency_columns = '["grp"]';

SELECT lamina.convert_table_sorted('hyb_src', 'hyb_tbl', ARRAY['domain', 'id']);
RESET lamina.regexp_replace_columns;
RESET lamina.byte_length_columns;
RESET lamina.frequency_column;
RESET lamina.integer_frequency_columns;

DO $$
DECLARE
    rec record;
    p jsonb;
    plan text;
BEGIN
    -- Source heap preserved with pre-conversion rows; no double-counting.
    ASSERT to_regclass('hyb_src') IS NOT NULL;
    ASSERT (SELECT count(*) FROM hyb_src) = 3;
    SELECT * INTO rec FROM lamina.tables WHERE name = 'hyb_tbl';
    ASSERT rec.row_count = 3;
    ASSERT rec.source_relid = 'hyb_src'::regclass;
    ASSERT rec.delta_table = format('lamina._delta_%s', rec.id);
    ASSERT to_regclass(rec.delta_table) IS NOT NULL;
    EXECUTE format('SELECT count(*) FROM %s', rec.delta_table) INTO strict rec;

    -- Steady-state fast path (delta = 0): plan_cache_hit, read_bytes = 0, use_file_ordering active.
    PERFORM lamina.profile_query('SELECT count(*) AS n FROM hyb_tbl');
    p := lamina.profile_query('SELECT count(*) AS n FROM hyb_tbl');
    ASSERT p->'rows' = '[{"n":3}]'::jsonb, p::text;
    ASSERT (p->>'plan_cache_hit')::boolean, p::text;
    ASSERT (p->>'read_bytes')::bigint = 0, p::text;

    SELECT string_agg(q->>'plan', E'\n') INTO plan
    FROM lamina.query('EXPLAIN SELECT domain, id FROM hyb_tbl ORDER BY domain ASC NULLS LAST, id ASC NULLS LAST LIMIT 5') q;
    ASSERT plan NOT LIKE '%SortExec:%', plan;

    -- 0-row INSERT short-circuits cleanly.
    INSERT INTO hyb_src SELECT * FROM hyb_src WHERE false;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '3';
END $$;

-- Savepoint: uncommitted insert -> hybrid query -> rollback restores fast path & plan cache.
SAVEPOINT sp_before_insert;
INSERT INTO hyb_src VALUES
    (4, 20, 'CC  ', 'https://gamma.example/4', '2026-01-03', '2026-01-03 07:08:09', 2.5),
    (5, 30, 'DD  ', 'https://alpha.example/5', '2026-01-04', '2026-01-04 10:11:12', 3.5);

DO $$
DECLARE
    p jsonb;
    plan text;
    res jsonb;
BEGIN
    -- row_count in lamina.tables still 3 (buffered in delta); query sees 5!
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 3;
    p := lamina.profile_query('SELECT count(*) AS n FROM hyb_tbl');
    ASSERT p->'rows' = '[{"n":5}]'::jsonb, p::text;
    ASSERT NOT (p->>'plan_cache_hit')::boolean, p::text;

    -- byte_length_columns + regexp_replace_columns + char(N) padding + WHERE + GROUP BY + self-join + ORDER BY LIMIT.
    SELECT jsonb_agg(q) INTO res FROM lamina.query(
        'SELECT id, code, domain, octet_length(domain) AS dl, domain_bytes FROM hyb_tbl WHERE id >= 3 ORDER BY id'
    ) q;
    ASSERT res = '[
        {"id":3,"domain":"alpha.example","dl":13,"domain_bytes":13},
        {"id":4,"code":"CC","domain":"gamma.example","dl":13,"domain_bytes":13},
        {"id":5,"code":"DD","domain":"alpha.example","dl":13,"domain_bytes":13}
    ]'::jsonb, res::text;

    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl a JOIN hyb_tbl b ON a.id = b.id') q) = '5';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl WHERE isnan(val)') q) = '1';

    -- When delta is non-empty, SortExec must not be elided.
    SELECT string_agg(q->>'plan', E'\n') INTO plan
    FROM lamina.query('EXPLAIN SELECT domain, id FROM hyb_tbl ORDER BY domain ASC NULLS LAST, id ASC NULLS LAST LIMIT 5') q;
    ASSERT plan LIKE '%SortExec:%', plan;
END $$;

ROLLBACK TO SAVEPOINT sp_before_insert;
DO $$
DECLARE p jsonb;
BEGIN
    -- Steady-state caches were NOT cleared by the rolled-back hybrid query!
    p := lamina.profile_query('SELECT count(*) AS n FROM hyb_tbl');
    ASSERT p->'rows' = '[{"n":3}]'::jsonb, p::text;
    ASSERT (p->>'plan_cache_hit')::boolean, p::text;
    ASSERT (p->>'read_bytes')::bigint = 0, p::text;
END $$;

-- 2. Explicit flush_table, ingest_batch_rows = -1 / 0 / N, detach/attach, DROP TABLE source, and compact_table.
SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO hyb_src VALUES
    (4, 20, 'CC  ', 'https://gamma.example/4', '2026-01-03', '2026-01-03 07:08:09', 2.5);
INSERT INTO hyb_src VALUES
    (5, 30, 'DD  ', 'https://alpha.example/5', '2026-01-04', '2026-01-04 10:11:12', 3.5);
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 3;
    ASSERT (SELECT lamina.flush_table('hyb_tbl')) = 2;
    ASSERT (SELECT lamina.flush_table('hyb_tbl')) = 0;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 5;
    ASSERT (SELECT count(*) FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'hyb_tbl')) = 2;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '5';
END $$;

-- Immediate flush mode (ingest_batch_rows = 0).
SET LOCAL lamina.ingest_batch_rows = 0;
INSERT INTO hyb_src VALUES
    (6, 30, 'EE  ', 'https://alpha.example/6', '2026-01-05', '2026-01-05 12:00:00', 4.5);
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 6;
    ASSERT (SELECT count(*) FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'hyb_tbl')) = 3;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '6';
END $$;

-- Threshold mode (ingest_batch_rows = 10): 4 rows stay buffered, +6 rows trigger auto-flush.
SET LOCAL lamina.ingest_batch_rows = 10;
INSERT INTO hyb_src SELECT i, 40, 'FF', 'https://delta.example/' || i, '2026-01-06', '2026-01-06 00:00:00', i FROM generate_series(7, 10) i;
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 6;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '10';
END $$;
INSERT INTO hyb_src SELECT i, 40, 'GG', 'https://delta.example/' || i, '2026-01-07', '2026-01-07 00:00:00', i FROM generate_series(11, 16) i;
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 16;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '16';
END $$;

-- Detach / idempotent attach / reject second live staging / allow attach after DROP TABLE old_source.
SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO hyb_src VALUES (17, 50, 'HH', 'https://omega.example/17', '2026-01-08', '2026-01-08 00:00:00', 5.5);

-- Idempotent re-attach preserves buffered row 17.
SELECT lamina.attach_staging_table('hyb_src', 'hyb_tbl');

CREATE TABLE hyb_src_2 (LIKE hyb_src);
DO $$
DECLARE failed boolean := false;
BEGIN
    BEGIN
        PERFORM lamina.attach_staging_table('hyb_src_2', 'hyb_tbl');
    EXCEPTION WHEN OTHERS THEN
        failed := true;
    END;
    ASSERT failed, 'expected second live staging table attachment to be rejected';
END $$;

-- Detach stops future inserts on hyb_src from entering delta, while keeping row 17.
SELECT lamina.detach_staging_table('hyb_src', 'hyb_tbl');
INSERT INTO hyb_src VALUES (18, 50, 'II', 'https://ignored.example/18', '2026-01-09', '2026-01-09 00:00:00', 6.5);
DO $$ BEGIN
    ASSERT (SELECT source_relid IS NULL FROM lamina.tables WHERE name = 'hyb_tbl');
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '17';
END $$;

-- Attach hyb_src_2, then DROP TABLE hyb_src_2 while buffered rows remain, then attach hyb_src_3.
SELECT lamina.attach_staging_table('hyb_src_2', 'hyb_tbl');
INSERT INTO hyb_src_2 VALUES (19, 50, 'JJ', 'https://alpha.example/19', '2026-01-10', '2026-01-10 00:00:00', 7.5);
DROP TABLE hyb_src_2;
CREATE TABLE hyb_src_3 (LIKE hyb_src);
SELECT lamina.attach_staging_table('hyb_src_3', 'hyb_tbl');
INSERT INTO hyb_src_3 VALUES (20, 50, 'KK', 'https://alpha.example/20', '2026-01-11', '2026-01-11 00:00:00', 8.5);
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '19';
END $$;

-- compact_table flushes pending delta rows first and collapses all segments cleanly.
DO $$
DECLARE p jsonb;
BEGIN
    ASSERT (SELECT lamina.compact_table('hyb_tbl')) = 19;
    ASSERT (SELECT count(*) FROM lamina.segments WHERE table_id = (SELECT id FROM lamina.tables WHERE name = 'hyb_tbl')) = 1;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_tbl') = 19;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_tbl') q) = '19';
    p := lamina.profile_query('SELECT count(*) AS n FROM hyb_tbl WHERE domain = ''alpha.example''');
    ASSERT p->'rows' = '[{"n":6}]'::jsonb, p::text;
END $$;

-- 3. 0-row converted table + delta rows + COPY FROM STDIN + non-superuser INSERT via SECURITY DEFINER.
CREATE TABLE hyb_empty (id bigint, label text);
SELECT lamina.convert_table('hyb_empty', 'hyb_empty_tbl');
INSERT INTO hyb_empty VALUES (101, 'first'), (102, NULL);
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_empty_tbl') q) = '2';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(id) AS s FROM hyb_empty_tbl') q) = '203';
END $$;

-- Schema mismatch on attach_staging_table rejected cleanly.
CREATE TABLE hyb_bad_stg (id integer, label text);
DO $$
DECLARE failed boolean := false;
BEGIN
    BEGIN
        PERFORM lamina.attach_staging_table('hyb_bad_stg', 'hyb_empty_tbl');
    EXCEPTION WHEN OTHERS THEN
        failed := true;
    END;
    ASSERT failed, 'expected schema mismatch on attach_staging_table to fail';
END $$;

-- Non-superuser INSERT privilege on attached heap table works (including immediate flush = 0).
CREATE ROLE hyb_writer;
GRANT INSERT, SELECT ON hyb_empty TO hyb_writer;
SET LOCAL lamina.ingest_batch_rows = 0;
SET LOCAL ROLE hyb_writer;
INSERT INTO hyb_empty VALUES (103, 'by_writer') RETURNING id;
DO $$
DECLARE failed boolean := false;
BEGIN
    BEGIN
        PERFORM lamina.flush_table('hyb_empty_tbl');
    EXCEPTION WHEN insufficient_privilege THEN
        failed := true;
    END;
    ASSERT failed, 'expected non-superuser flush_table to fail';
END $$;
RESET ROLE;
REVOKE ALL ON hyb_empty FROM hyb_writer;
DROP ROLE hyb_writer;
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_empty_tbl') = 3;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_empty_tbl') q) = '3';
END $$;

-- COPY ... FROM STDIN ingests all rows cleanly via statement trigger.
SET LOCAL lamina.ingest_batch_rows = -1;
COPY hyb_empty (id, label) FROM STDIN;
104	copied_one
105	copied_two
\.
COPY hyb_empty (id, label) FROM STDIN;
\.
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_empty_tbl') q) = '5';
    ASSERT (SELECT lamina.flush_table('hyb_empty_tbl')) = 2;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'hyb_empty_tbl') = 5;
END $$;

-- Cleanup trigger on DELETE FROM lamina.tables drops _delta_ and trigger cleanly.
DO $$
DECLARE
    tid bigint;
    dname text;
BEGIN
    SELECT id, delta_table INTO tid, dname FROM lamina.tables WHERE name = 'hyb_tbl';
    DELETE FROM lamina.tables WHERE id = tid;
    ASSERT to_regclass(dname) IS NULL, 'expected cleanup trigger to drop delta table';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
        WHERE tgrelid = 'hyb_src_3'::regclass AND tgname = format('_lamina_ingest_%s', tid)
    ), 'expected cleanup trigger to drop ingest trigger';
END $$;

-- 4. 0.2.0 -> 0.3.0 upgrade preserves 0.2.0 cutover semantics, and attach_staging_table enables hybrid ingestion.
SAVEPOINT sp_upgrade;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.2.0';
CREATE TABLE hyb_leg_src (k integer, label text);
INSERT INTO hyb_leg_src VALUES (20, 'old-b'), (10, 'old-a');
SELECT lamina.convert_table_sorted('hyb_leg_src', 'hyb_leg_tbl', ARRAY['k']);
DO $$ BEGIN
    ASSERT to_regclass('hyb_leg_src') IS NULL, 'expected 0.2.0 conversion to drop source heap';
END $$;
ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
CREATE TABLE hyb_leg_stg (k integer, label text);
SELECT lamina.attach_staging_table('hyb_leg_stg', 'hyb_leg_tbl');
SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO hyb_leg_stg VALUES (15, 'new-mid');
DO $$
DECLARE rec record;
BEGIN
    SELECT * INTO rec FROM lamina.tables WHERE name = 'hyb_leg_tbl';
    ASSERT rec.sort_keys = ARRAY['k'];
    ASSERT rec.source_schema IS NOT NULL AND rec.config IS NOT NULL;
    ASSERT rec.source_relid = 'hyb_leg_stg'::regclass;
    ASSERT rec.delta_table = format('lamina._delta_%s', rec.id);
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_leg_tbl') q) = '3';
    ASSERT (SELECT lamina.flush_table('hyb_leg_tbl')) = 1;
    ASSERT (SELECT lamina.compact_table('hyb_leg_tbl')) = 3;
END $$;
ROLLBACK TO SAVEPOINT sp_upgrade;
RESET lamina.ingest_batch_rows;

-- 5. Infinity date/timestamp and upper Arrow TimestampMicrosecond overflow rejected atomically at INSERT time without poisoning delta/query/flush/compact.
CREATE TABLE hyb_inf_src (id bigint, d date, ts timestamp);
INSERT INTO hyb_inf_src VALUES
    (1, '2026-01-01', '2026-01-01 00:00:00'),
    (2, NULL, NULL);
SELECT lamina.convert_table('hyb_inf_src', 'hyb_inf_tbl');

DO $$
DECLARE
    failed boolean;
    bad_case record;
BEGIN
    -- Default ingest_batch_rows (131072): buffered trigger path must reject infinity and > Arrow max timestamp atomically.
    ASSERT current_setting('lamina.ingest_batch_rows')::int = 131072;
    FOR bad_case IN
        SELECT * FROM (VALUES
            (3::bigint, 'infinity'::date, '2026-01-02 00:00:00'::timestamp),
            (4::bigint, '-infinity'::date, NULL::timestamp),
            (5::bigint, '2026-01-02'::date, 'infinity'::timestamp),
            (6::bigint, NULL::date, '-infinity'::timestamp),
            (14::bigint, NULL::date, '294247-01-10 04:00:54.775808'::timestamp)
        ) AS t(id, d, ts)
    LOOP
        failed := false;
        BEGIN
            INSERT INTO hyb_inf_src VALUES (bad_case.id, bad_case.d, bad_case.ts);
        EXCEPTION WHEN check_violation THEN
            failed := true;
        END;
        ASSERT failed, format('expected check_violation for default ingest_batch_rows on id=%s', bad_case.id);
    END LOOP;
END $$;

SET LOCAL lamina.ingest_batch_rows = -1;
DO $$
DECLARE
    failed boolean;
    bad_case record;
BEGIN
    -- Explicit buffer-only mode (-1): must also reject infinity and > Arrow max timestamp atomically.
    FOR bad_case IN
        SELECT * FROM (VALUES
            (7::bigint, 'infinity'::date, NULL::timestamp),
            (8::bigint, '-infinity'::date, NULL::timestamp),
            (9::bigint, NULL::date, 'infinity'::timestamp),
            (10::bigint, NULL::date, '-infinity'::timestamp),
            (15::bigint, NULL::date, '294247-01-10 04:00:54.775808'::timestamp)
        ) AS t(id, d, ts)
    LOOP
        failed := false;
        BEGIN
            INSERT INTO hyb_inf_src VALUES (bad_case.id, bad_case.d, bad_case.ts);
        EXCEPTION WHEN check_violation THEN
            failed := true;
        END;
        ASSERT failed, format('expected check_violation for ingest_batch_rows=-1 on id=%s', bad_case.id);
    END LOOP;
END $$;

-- Valid NULL, finite values, and exact Arrow TimestampMicrosecond upper bound ('294247-01-10 04:00:54.775807') continue to work, and query/flush/compact remain unpoisoned.
INSERT INTO hyb_inf_src VALUES
    (11, NULL, NULL),
    (12, '2026-02-02', '2026-02-02 12:34:56'),
    (16, NULL, '294247-01-10 04:00:54.775807'::timestamp);
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM hyb_inf_src) = 5;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, sum(id) AS s FROM hyb_inf_tbl') q) = '{"n":5,"s":42}'::jsonb;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n FROM hyb_inf_tbl WHERE ts > TIMESTAMP ''2026-02-02 12:34:56''') q) = '{"n":1}'::jsonb;
    ASSERT (SELECT q FROM lamina.query('SELECT id FROM hyb_inf_tbl WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1') q) = '{"id":16}'::jsonb;
    ASSERT (SELECT lamina.flush_table('hyb_inf_tbl')) = 3;
    INSERT INTO hyb_inf_src VALUES (13, '2026-03-03', NULL);
    ASSERT (SELECT lamina.compact_table('hyb_inf_tbl')) = 6;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, sum(id) AS s FROM hyb_inf_tbl') q) = '{"n":6,"s":55}'::jsonb;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n FROM hyb_inf_tbl WHERE ts > TIMESTAMP ''2026-02-02 12:34:56''') q) = '{"n":1}'::jsonb;
    ASSERT (SELECT q FROM lamina.query('SELECT id FROM hyb_inf_tbl WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1') q) = '{"id":16}'::jsonb;
END $$;
RESET lamina.ingest_batch_rows;

-- 6. INSERT ... ON CONFLICT DO NOTHING / DO UPDATE and MERGE on attached heap tables.
CREATE TABLE hyb_upsert_src (id bigint PRIMARY KEY, tag text);
INSERT INTO hyb_upsert_src VALUES (1, 'init-1'), (2, 'init-2');
SELECT lamina.convert_table_sorted('hyb_upsert_src', 'hyb_upsert_tbl', ARRAY['id']);

SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO hyb_upsert_src VALUES (2, 'dup-2'), (3, 'ins-3')
    ON CONFLICT (id) DO NOTHING;
INSERT INTO hyb_upsert_src VALUES (1, 'upd-1'), (4, 'ins-4')
    ON CONFLICT (id) DO UPDATE SET tag = EXCLUDED.tag;
MERGE INTO hyb_upsert_src AS dst
    USING (VALUES (2, 'merged-2'), (5, 'merged-5')) AS src(id, tag)
    ON dst.id = src.id
    WHEN MATCHED THEN UPDATE SET tag = src.tag
    WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (src.id, src.tag);
-- All-conflicting no-op INSERT must produce 0 new delta rows.
INSERT INTO hyb_upsert_src VALUES (1, 'noop-1') ON CONFLICT (id) DO NOTHING;

DO $$ BEGIN
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, count(DISTINCT id) AS d, sum(id) AS s FROM hyb_upsert_tbl') q)
        = '{"n":5,"d":5,"s":15}'::jsonb;
    ASSERT (SELECT lamina.flush_table('hyb_upsert_tbl')) = 3;
    ASSERT (SELECT lamina.compact_table('hyb_upsert_tbl')) = 5;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, count(DISTINCT id) AS d, sum(id) AS s FROM hyb_upsert_tbl') q)
        = '{"n":5,"d":5,"s":15}'::jsonb;
END $$;
RESET lamina.ingest_batch_rows;

-- 7. Streaming PgDeltaExec: selective projection, derived columns, LIMIT pushdown, tight memory budget, and zero cursor leaks.
CREATE TABLE hyb_stream_src (id bigint, url text, payload text);
INSERT INTO hyb_stream_src VALUES (1, 'https://base.example/0', repeat('x', 512));
SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SET LOCAL lamina.byte_length_columns = '{"payload":"payload_bytes"}';
SELECT lamina.convert_table('hyb_stream_src', 'hyb_stream_tbl');
RESET lamina.regexp_replace_columns;
RESET lamina.byte_length_columns;

SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO hyb_stream_src
SELECT i::bigint, 'https://host' || (i % 5)::text || '.example/p', repeat('w', 512)
FROM generate_series(2, 25001) i;

-- Under 2 MiB memory budget (far smaller than the >12 MiB full delta backlog),
-- selective LIMIT 1, COUNT(*), and derived-column projections succeed and leave 0 open cursors.
SET LOCAL lamina.memory_limit_mb = 2;
DO $$
DECLARE
    plan_txt text;
    len_row jsonb;
BEGIN
    SELECT string_agg(q->>'plan', E'\n') INTO plan_txt
    FROM lamina.query('EXPLAIN SELECT id FROM hyb_stream_tbl LIMIT 1') q;
    ASSERT plan_txt LIKE '%PgDeltaExec%', format('expected PgDeltaExec in plan: %s', plan_txt);

    ASSERT (SELECT q->>'id' FROM lamina.query('SELECT id FROM hyb_stream_tbl LIMIT 1') q) IS NOT NULL;
    ASSERT (SELECT count(*) FROM pg_cursors) = 0, 'delta cursor leaked after LIMIT 1';

    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM hyb_stream_tbl') q) = '25001';
    ASSERT (SELECT count(*) FROM pg_cursors) = 0, 'delta cursor leaked after COUNT(*)';

    SELECT q INTO len_row
    FROM lamina.query('SELECT id, domain, octet_length(payload) AS bl FROM hyb_stream_tbl WHERE id = 25001') q;
    ASSERT len_row = '{"id":25001,"domain":"host1.example","bl":512}'::jsonb,
        format('unexpected derived streaming row: %s', len_row);
    ASSERT (SELECT count(*) FROM pg_cursors) = 0, 'delta cursor leaked after filtered derived scan';
END $$;
RESET lamina.memory_limit_mb;
RESET lamina.ingest_batch_rows;

ROLLBACK;

SELECT 'hybrid ingestion tests passed' AS result;
