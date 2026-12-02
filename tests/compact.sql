\set ON_ERROR_STOP on

-- All compaction SQL integration tests run inside a transaction so existing
-- fixtures (events, sorted_events) remain intact for recovery-test.sh.
BEGIN;

-- 1. 0-row unsorted and sorted compaction, 1-segment compaction, and exact 131,072 boundaries.
CREATE TABLE cmp_zero_src (id bigint, tag text);
SELECT lamina.convert_table('cmp_zero_src', 'cmp_zero_unsorted');
CREATE TABLE cmp_zero_src2 (id bigint, tag text);
SELECT lamina.convert_table_sorted('cmp_zero_src2', 'cmp_zero_sorted', ARRAY['id']);

DO $$
DECLARE
    ret bigint;
    seg_cnt bigint;
    ords integer[];
BEGIN
    ret := lamina.compact_table('cmp_zero_unsorted');
    ASSERT ret = 0, format('expected 0 for empty unsorted compaction, got %s', ret);
    SELECT count(*), array_agg(s.ordinal ORDER BY s.ordinal) INTO seg_cnt, ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_zero_unsorted';
    ASSERT seg_cnt = 1 AND ords = ARRAY[0], format('unexpected empty ordinals: %s', ords);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_zero_unsorted') = 0;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_zero_unsorted') q) = '0';

    ret := lamina.compact_table('cmp_zero_sorted');
    ASSERT ret = 0;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_zero_sorted';
    ASSERT ords = ARRAY[0];
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_zero_sorted') q) = '0';
END $$;

-- Unsorted multi-segment compaction (4 small segments -> 1 segment at ordinal 0).
CREATE TABLE cmp_uns_base AS SELECT i::bigint AS id, 'u_' || (i % 7)::text AS tag FROM generate_series(1, 500) i;
SELECT lamina.convert_table('cmp_uns_base', 'cmp_unsorted');
CREATE TABLE cmp_uns_s1 AS SELECT i::bigint AS id, 'u_' || (i % 7)::text AS tag FROM generate_series(501, 800) i;
SELECT lamina.append_table('cmp_uns_s1', 'cmp_unsorted');
CREATE TABLE cmp_uns_s2 AS SELECT i::bigint AS id, 'u_' || (i % 7)::text AS tag FROM generate_series(801, 1000) i;
SELECT lamina.append_table('cmp_uns_s2', 'cmp_unsorted');
DO $$
DECLARE
    ret bigint;
    ords integer[];
BEGIN
    ret := lamina.compact_table('cmp_unsorted');
    ASSERT ret = 1000;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_unsorted';
    ASSERT ords = ARRAY[0], format('expected 1 segment [0], got %s', ords);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_unsorted') = 1000;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, sum(id) AS s FROM cmp_unsorted') q) = '{"n":1000,"s":500500}'::jsonb;
END $$;

-- Exact 131,071 / 131,072 / 131,073 segment boundaries.
CREATE TABLE cmp_bnd_base AS SELECT i::bigint AS id FROM generate_series(1, 100000) i;
SELECT lamina.convert_table_sorted('cmp_bnd_base', 'cmp_bnd', ARRAY['id']);
CREATE TABLE cmp_bnd_s1 AS SELECT i::bigint AS id FROM generate_series(100001, 131071) i;
SELECT lamina.append_table('cmp_bnd_s1', 'cmp_bnd');
DO $$ DECLARE ret bigint; ords integer[]; BEGIN
    ret := lamina.compact_table('cmp_bnd');
    ASSERT ret = 131071;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_bnd';
    ASSERT ords = ARRAY[0], format('131071 rows must produce [0], got %s', ords);
END $$;

CREATE TABLE cmp_bnd_s2 AS SELECT 131072::bigint AS id;
SELECT lamina.append_table('cmp_bnd_s2', 'cmp_bnd');
DO $$ DECLARE ret bigint; ords integer[]; BEGIN
    ret := lamina.compact_table('cmp_bnd');
    ASSERT ret = 131072;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_bnd';
    ASSERT ords = ARRAY[0], format('131072 rows must produce [0], got %s', ords);
END $$;

CREATE TABLE cmp_bnd_s3 AS SELECT 131073::bigint AS id;
SELECT lamina.append_table('cmp_bnd_s3', 'cmp_bnd');
DO $$ DECLARE ret bigint; ords integer[]; BEGIN
    ret := lamina.compact_table('cmp_bnd');
    ASSERT ret = 131073;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_bnd';
    ASSERT ords = ARRAY[0, 1], format('131073 rows must produce [0, 1], got %s', ords);
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_bnd') q) = '131073';
END $$;

-- 2. Overlapping & null-guard segments (> 131,072 rows) -> SortPreservingMergeExec with ZERO SortExec!
CREATE TABLE cmp_null_base (k integer, tag text);
INSERT INTO cmp_null_base SELECT i, 'seg0' FROM generate_series(50000, 140000) i;
INSERT INTO cmp_null_base VALUES (NULL, 'seg0_null_a'), (NULL, 'seg0_null_b');
SELECT lamina.convert_table_sorted('cmp_null_base', 'cmp_null_multi', ARRAY['k', 'tag']);

CREATE TABLE cmp_null_stg (k integer, tag text);
INSERT INTO cmp_null_stg SELECT i, 'seg1' FROM generate_series(1, 70000) i;
SELECT lamina.append_table('cmp_null_stg', 'cmp_null_multi');

DO $$
DECLARE
    p_before jsonb;
    p_after jsonb;
    plan_before text;
    plan_after text;
    ret bigint;
    ords integer[];
    last_rows jsonb;
BEGIN
    SET LOCAL lamina.profile_execution = on;
    SET LOCAL lamina.use_file_ordering = on;
    SET LOCAL lamina.query_workers = 1;

    p_before := lamina.profile_query('SELECT k, tag FROM cmp_null_multi ORDER BY k ASC NULLS LAST, tag ASC NULLS LAST LIMIT 50');
    plan_before := p_before->>'execution_plan';
    ASSERT plan_before LIKE '%SortExec:%', format('expected SortExec before compaction: %s', plan_before);

    RESET lamina.profile_execution;
    RESET lamina.use_file_ordering;
    RESET lamina.query_workers;

    ret := lamina.compact_table('cmp_null_multi');
    ASSERT ret = 160003, format('expected 160003 rows, got %s', ret);
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_null_multi';
    ASSERT ords = ARRAY[0, 1], format('expected [0, 1], got %s', ords);

    SET LOCAL lamina.profile_execution = on;
    SET LOCAL lamina.use_file_ordering = on;
    SET LOCAL lamina.query_workers = 4;

    p_after := lamina.profile_query('SELECT k, tag FROM cmp_null_multi ORDER BY k ASC NULLS LAST, tag ASC NULLS LAST LIMIT 50');
    plan_after := p_after->>'execution_plan';
    ASSERT plan_after LIKE '%SortPreservingMergeExec:%', format('expected SortPreservingMergeExec after compaction: %s', plan_after);
    ASSERT plan_after NOT LIKE '%SortExec:%', format('expected ZERO SortExec after compaction: %s', plan_after);

    -- Verify NULLs moved strictly to the end after compaction (first 2 rows of DESC NULLS FIRST).
    SELECT jsonb_agg(q) INTO last_rows
    FROM lamina.query('SELECT k, tag FROM cmp_null_multi ORDER BY k DESC NULLS FIRST, tag ASC NULLS LAST LIMIT 3') q;
    ASSERT (last_rows->0->>'tag') = 'seg0_null_a' AND (last_rows->1->>'tag') = 'seg0_null_b' AND (last_rows->2->>'k')::int = 140000,
        format('unexpected NULLS position after compaction: %s', last_rows);
END $$;
RESET ALL;

-- Utf8 COLLATE "C" & NULLS LAST ordering check across compaction.
CREATE TABLE cmp_utf8_base (s text, id integer);
INSERT INTO cmp_utf8_base VALUES ('z', 1), ('A', 2), (NULL, 3), ('a', 4);
SELECT lamina.convert_table_sorted('cmp_utf8_base', 'cmp_utf8', ARRAY['s', 'id']);
CREATE TABLE cmp_utf8_stg (s text, id integer);
INSERT INTO cmp_utf8_stg VALUES ('Z', 5), ('b', 6), ('A', 1), (NULL, 7);
SELECT lamina.append_table('cmp_utf8_stg', 'cmp_utf8');
SELECT lamina.compact_table('cmp_utf8');
DO $$
DECLARE
    actual jsonb;
    expected jsonb;
BEGIN
    SELECT jsonb_agg(q) INTO actual FROM lamina.query('SELECT s, id FROM cmp_utf8 ORDER BY s ASC NULLS LAST, id ASC NULLS LAST') q;
    expected := '[
        {"s":"A","id":1},
        {"s":"A","id":2},
        {"s":"Z","id":5},
        {"s":"a","id":4},
        {"s":"b","id":6},
        {"s":"z","id":1},
        {"id":3},
        {"id":7}
    ]'::jsonb;
    -- jsonb_strip_nulls style: DataFusion omits NULL fields in jsonb rows.
    SELECT jsonb_agg(jsonb_strip_nulls(elem)) INTO expected FROM jsonb_array_elements(expected) elem;
    ASSERT actual = expected, format('COLLATE C ordering mismatch: %s vs %s', actual, expected);
END $$;

-- 3. Fresh whole-table vocabulary & all 9 summaries + lexical::First + derived columns + writer options!
SET LOCAL lamina.storage_compression = 'lz4';
SET LOCAL lamina.row_group_rows = 8192;
SET LOCAL lamina.dictionary_limit_kb = 256;
SET LOCAL lamina.column_dictionary_limit_kb = '{"url":512,"domain":512}';
SET LOCAL lamina.column_compression = '{"raw":"zstd","domain_bytes":"lz4"}';
SET LOCAL lamina.integer_encodings = '{"id":"delta"}';
SET LOCAL lamina.bloom_columns = '["id","domain"]';
SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SET LOCAL lamina.byte_length_columns = '{"domain":"domain_bytes"}';
SET LOCAL lamina.distinct_column = 'domain';
SET LOCAL lamina.ordered_prefix_columns = '["ts","domain"]';
SET LOCAL lamina.frequency_column = 'domain';
SET LOCAL lamina.integer_frequency_columns = '["id","grp"]';
SET LOCAL lamina.grouped_byte_lengths = '["grp","domain"]';
SET LOCAL lamina.frequency_distinct_column = 'uid';
SET LOCAL lamina.frequent_text_lengths = '["domain","raw"]';
SET LOCAL lamina.grouped_distinct_pairs = '["grp","uid"]';

CREATE TABLE cmp_rich_base (
    id bigint,
    uid bigint,
    grp integer,
    ts timestamp,
    url varchar(128),
    raw text
);
INSERT INTO cmp_rich_base
SELECT
    i::bigint,
    (i % 40)::bigint,
    (i % 4)::int,
    timestamp '2026-02-01 00:00:00' + (i * interval '1 second'),
    CASE WHEN i % 25 = 0 THEN ''
         WHEN i % 3 = 0 THEN 'https://beta.example/p'
         ELSE 'https://alpha.example/p' END,
    CASE WHEN i % 19 = 0 THEN NULL WHEN i % 11 = 0 THEN '' ELSE 'base_' || (i % 7)::text END
FROM generate_series(1, 2000) i;

CREATE TABLE cmp_rich_expected AS TABLE cmp_rich_base;
SELECT lamina.convert_table_sorted('cmp_rich_base', 'cmp_rich', ARRAY['domain', 'id']);
RESET ALL;

-- Append overlapping heavy hitters ('zeta.example', grp=99) exceeding 131,072 total rows.
CREATE TABLE cmp_rich_stg1 AS
SELECT
    (1000 + i)::bigint AS id,
    (i % 60)::bigint AS uid,
    CASE WHEN i % 2 = 0 THEN 99 ELSE (i % 5)::int END AS grp,
    timestamp '2026-01-15 00:00:00' + (i * interval '1 second') AS ts,
    CASE WHEN i % 17 = 0 THEN ''
         WHEN i % 3 = 0 THEN 'https://gamma.example/q'
         ELSE 'https://zeta.example/q' END::varchar(128) AS url,
    'stg1_' || (i % 9)::text AS raw
FROM generate_series(1, 10000) i;
INSERT INTO cmp_rich_expected SELECT * FROM cmp_rich_stg1;
SELECT lamina.append_table('cmp_rich_stg1', 'cmp_rich');

CREATE TABLE cmp_rich_stg2 AS
SELECT
    (500 + i)::bigint AS id,
    (i % 90)::bigint AS uid,
    CASE WHEN i % 3 <> 0 THEN 99 ELSE (i % 6)::int END AS grp,
    timestamp '2026-01-20 00:00:00' + (i * interval '1 second') AS ts,
    CASE WHEN i % 31 = 0 THEN ''
         WHEN i % 4 = 0 THEN 'https://alpha.example/r'
         ELSE 'https://zeta.example/r' END::varchar(128) AS url,
    'stg2_' || (i % 8)::text AS raw
FROM generate_series(1, 130000) i;
INSERT INTO cmp_rich_expected SELECT * FROM cmp_rich_stg2;
SELECT lamina.append_table('cmp_rich_stg2', 'cmp_rich');

DO $$
DECLARE
    p jsonb;
    expected jsonb;
    ords integer[];
    ret bigint;
BEGIN
    -- Verify fallback before compaction on LAMSTR01 and IFN1.
    p := lamina.profile_query('SELECT count(DISTINCT domain) AS n FROM cmp_rich');
    ASSERT NOT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSTR01 fallback pre-compact: %s', p);
    p := lamina.profile_query('SELECT grp, count(*) AS n FROM cmp_rich GROUP BY grp ORDER BY n DESC, grp LIMIT 2');
    ASSERT COALESCE(p->'exact_top_count'->>'strategy', '') <> 'integer_frequency_summary',
        format('expected IFN1 fallback pre-compact: %s', p);

    ret := lamina.compact_table('cmp_rich');
    ASSERT ret = 142000, format('expected 142000 rows, got %s', ret);
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_rich';
    ASSERT ords = ARRAY[0, 1], format('expected [0, 1], got %s', ords);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_rich') = 142000;

    -- 1) FQC2 frequency_summary with fresh vocabulary ('zeta.example' must be #1!)
    p := lamina.profile_query('SELECT domain, count(*) AS n FROM cmp_rich WHERE domain <> '''' GROUP BY domain ORDER BY n DESC, domain LIMIT 3');
    ASSERT (p->'exact_top_count'->>'strategy') = 'frequency_summary', format('expected FQC2 after compact: %s', p);
    ASSERT (p->'rows'->0->>'domain') = 'zeta.example', format('expected zeta.example #1, got %s', p->'rows');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT domain, count(*)::bigint AS n
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain FROM cmp_rich_expected) s
        WHERE domain <> '' GROUP BY domain ORDER BY n DESC, domain COLLATE "C" LIMIT 3
    ) t;
    ASSERT (p->'rows') = expected, format('FQC2 mismatch: %s vs %s', p->'rows', expected);

    -- 2) lexical::First ordered_text_summary
    p := lamina.profile_query('SELECT domain FROM cmp_rich WHERE domain <> '''' ORDER BY domain LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'ordered_text_summary', format('expected lexical::First after compact: %s', p);

    -- 3) IFN1 / IFP1 re-engaged for grp (99 must be #1!) and id
    p := lamina.profile_query('SELECT grp, count(*) AS n FROM cmp_rich GROUP BY grp ORDER BY n DESC, grp LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'integer_frequency_summary',
        format('expected IFN1 re-engaged after compact: %s', p);
    ASSERT (p->'rows'->0->>'grp')::int = 99;
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, count(*)::bigint AS n FROM cmp_rich_expected GROUP BY grp ORDER BY n DESC, grp LIMIT 2
    ) t;
    ASSERT (p->'rows') = expected;

    p := lamina.profile_query('SELECT sum(id) AS s, count(id) AS c FROM cmp_rich');
    SELECT jsonb_build_array(jsonb_build_object('s', sum(id), 'c', count(id))) INTO expected FROM cmp_rich_expected;
    ASSERT (p->'rows') = expected;

    -- 4) LAMSTR01 + LMDS0001 re-engaged (sealed_distinct = true)
    p := lamina.profile_query('SELECT count(DISTINCT domain) AS n FROM cmp_rich');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSTR01 re-engaged after compact: %s', p);
    SELECT jsonb_build_array(jsonb_build_object('n', count(DISTINCT regexp_replace(url, '^https?://([^/]+)/.*$', '\1'))))
    INTO expected FROM cmp_rich_expected;
    ASSERT (p->'rows') = expected;

    -- 5) OPX1 ordered_prefix
    p := lamina.profile_query('SELECT domain FROM cmp_rich ORDER BY ts, domain LIMIT 5');
    ASSERT (p->'cache_usage'->>'ordered_prefix')::boolean, format('expected OPX1 after compact: %s', p);
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain
        FROM (SELECT ts, regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain FROM cmp_rich_expected) s
        ORDER BY ts ASC NULLS LAST, domain COLLATE "C" ASC NULLS LAST LIMIT 5
    ) t;
    ASSERT (p->'rows') = expected;

    -- 6) LAMFSET1 frequent_group_distinct_sets
    p := lamina.profile_query('SELECT domain, count(DISTINCT uid) AS d FROM cmp_rich WHERE domain <> '''' GROUP BY domain ORDER BY d DESC, domain LIMIT 3');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT domain, count(DISTINCT uid)::bigint AS d
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, uid FROM cmp_rich_expected) s
        WHERE domain <> '' GROUP BY domain ORDER BY d DESC, domain COLLATE "C" LIMIT 3
    ) t;
    ASSERT (p->'rows') = expected;

    -- 7) LAMGLEN1/2 + byte_length_columns rewrite
    p := lamina.profile_query('SELECT grp, sum(octet_length(domain)) AS b FROM cmp_rich WHERE domain <> '''' GROUP BY grp ORDER BY grp');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, sum(octet_length(regexp_replace(url, '^https?://([^/]+)/.*$', '\1')))::bigint AS b
        FROM cmp_rich_expected WHERE regexp_replace(url, '^https?://([^/]+)/.*$', '\1') <> ''
        GROUP BY grp ORDER BY grp
    ) t;
    ASSERT (p->'rows') = expected;

    -- 8) LAMTLEN1 frequent_text_lengths with fresh vocabulary ('zeta.example')
    p := lamina.profile_query('SELECT domain, count(*) AS n, min(raw) AS m FROM cmp_rich WHERE raw <> '''' GROUP BY domain HAVING count(*) > 500 ORDER BY domain');
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain, count(*)::bigint AS n, min(raw COLLATE "C") AS m
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, raw FROM cmp_rich_expected) s
        WHERE raw <> '' GROUP BY domain HAVING count(*) > 500 ORDER BY domain COLLATE "C" NULLS LAST
    ) t;
    ASSERT (p->'rows') = expected;

    -- 9) LMPAIR01 grouped_distinct_pairs
    p := lamina.profile_query('SELECT grp, count(DISTINCT uid) AS d FROM cmp_rich GROUP BY grp ORDER BY grp');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, count(DISTINCT uid)::bigint AS d FROM cmp_rich_expected GROUP BY grp ORDER BY grp
    ) t;
    ASSERT (p->'rows') = expected;

    -- SortPreservingMergeExec with ZERO SortExec on derived regex sort key!
    SET LOCAL lamina.profile_execution = on;
    p := lamina.profile_query('SELECT domain, id FROM cmp_rich ORDER BY domain ASC NULLS LAST, id ASC NULLS LAST LIMIT 20');
    ASSERT (p->>'execution_plan') LIKE '%SortPreservingMergeExec:%' AND (p->>'execution_plan') NOT LIKE '%SortExec:%',
        format('expected SortPreservingMergeExec without SortExec on cmp_rich: %s', p->>'execution_plan');
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain, id
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, id FROM cmp_rich_expected) s
        ORDER BY domain COLLATE "C" ASC NULLS LAST, id ASC NULLS LAST LIMIT 20
    ) t;
    ASSERT (p->'rows') = expected;
END $$;
RESET ALL;

-- LAMSRUN1 (integer sort_key) overlapping fallback -> re-engages after compaction!
SET LOCAL lamina.distinct_column = 'k';
CREATE TABLE cmp_int_run_base AS SELECT i AS k FROM generate_series(1, 100) i;
SELECT lamina.convert_table_sorted('cmp_int_run_base', 'cmp_int_run', ARRAY['k']);
RESET lamina.distinct_column;
CREATE TABLE cmp_int_run_s1 AS SELECT i AS k FROM generate_series(50, 150) i;
SELECT lamina.append_table('cmp_int_run_s1', 'cmp_int_run');
DO $$ DECLARE p jsonb; BEGIN
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM cmp_int_run');
    ASSERT NOT (p->'cache_usage'->>'sealed_distinct')::boolean;
    PERFORM lamina.compact_table('cmp_int_run');
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM cmp_int_run');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSRUN1 re-engaged: %s', p);
    ASSERT (p->'rows'->0->>'n')::int = 150;
END $$;

-- 4. Tight memory_limit_mb spill-sort compaction + packed_spill_sort + memory exhaustion atomicity.
CREATE TABLE cmp_spill_base AS SELECT (i * 2)::bigint AS k, repeat(md5(i::text), 4) AS pad FROM generate_series(1, 80000) i;
SELECT lamina.convert_table_sorted('cmp_spill_base', 'cmp_spill', ARRAY['k']);
CREATE TABLE cmp_spill_stg AS SELECT (i * 2 - 1)::bigint AS k, repeat(md5((80000 + i)::text), 4) AS pad FROM generate_series(1, 80000) i;
SELECT lamina.append_table('cmp_spill_stg', 'cmp_spill');
DO $$
DECLARE
    ret bigint;
    top5 jsonb;
    oom_failed boolean := false;
BEGIN
    SET LOCAL lamina.memory_limit_mb = 1;
    BEGIN
        PERFORM lamina.compact_table('cmp_spill');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT ILIKE '%resources exhausted%' AND SQLERRM NOT ILIKE '%memory%' THEN
            RAISE;
        END IF;
        oom_failed := true;
    END;
    ASSERT oom_failed, 'expected 1 MB budget to fail cleanly';

    SET LOCAL lamina.memory_limit_mb = 8;
    SET LOCAL lamina.batch_size = 4096;
    SET LOCAL lamina.query_workers = 2;
    SET LOCAL lamina.packed_spill_sort = on;
    ret := lamina.compact_table('cmp_spill');
    ASSERT ret = 160000;
    SELECT jsonb_agg(q) INTO top5 FROM lamina.query('SELECT k FROM cmp_spill ORDER BY k ASC NULLS LAST LIMIT 5') q;
    ASSERT top5 = '[{"k":1},{"k":2},{"k":3},{"k":4},{"k":5}]'::jsonb, format('unexpected spill-sort output: %s', top5);
END $$;
RESET ALL;

-- 5. Same-transaction append_table + compact_table and SAVEPOINT ROLLBACK atomicity.
CREATE TABLE cmp_tx_base AS SELECT i::bigint AS k FROM generate_series(1, 50) i;
SELECT lamina.convert_table_sorted('cmp_tx_base', 'cmp_tx', ARRAY['k']);
SAVEPOINT before_tx_compact;
CREATE TABLE cmp_tx_stg AS SELECT i::bigint AS k FROM generate_series(25, 75) i;
SELECT lamina.append_table('cmp_tx_stg', 'cmp_tx');
DO $$ DECLARE ret bigint; BEGIN
    ret := lamina.compact_table('cmp_tx');
    ASSERT ret = 101;
    ASSERT (SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_tx') = 1;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_tx') q) = '101';
END $$;
ROLLBACK TO SAVEPOINT before_tx_compact;
RELEASE SAVEPOINT before_tx_compact;
DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_tx') = 50;
    ASSERT (SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_tx') = 1;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_tx') q) = '50';
END $$;

-- 6. Legacy 0.2.0 -> 0.3.0 upgraded table compaction (including pre-0.3.0 regexp_replace_columns & byte_length_columns).
SAVEPOINT before_legacy_compact;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.2.0';

CREATE TABLE leg_c_uns_src AS SELECT i::bigint AS id, 'lbl_' || i::text AS lbl FROM generate_series(1, 10) i;
SELECT lamina.convert_table('leg_c_uns_src', 'leg_c_uns');

CREATE TABLE leg_c_srt_src AS SELECT i AS k, 'x_' || i::text AS v FROM generate_series(10, 30) i;
SELECT lamina.convert_table_sorted('leg_c_srt_src', 'leg_c_srt', ARRAY['k']);

CREATE TABLE leg_c_rx_src AS
SELECT i AS id, 'https://host' || (i % 3)::text || '.example/p' AS url FROM generate_series(1, 50) i;
SELECT set_config(
    'lamina.regexp_replace_columns',
    jsonb_build_object('domain', jsonb_build_array('url', '^https?://([^/]+)/.*$', '\1'))::text,
    true
);
SET LOCAL lamina.byte_length_columns = '{"domain":"domain_bytes"}';
SELECT lamina.convert_table_sorted('leg_c_rx_src', 'leg_c_rx', ARRAY['domain', 'id']);
RESET ALL;

ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';

-- Append overlapping batch to leg_c_srt, then compact all legacy tables (including leg_c_rx!).
CREATE TABLE leg_c_srt_stg AS SELECT i AS k, 'y_' || i::text AS v FROM generate_series(1, 15) i;
SELECT lamina.append_table('leg_c_srt_stg', 'leg_c_srt');

DO $$
DECLARE
    fn_oid oid;
    ret bigint;
    p jsonb;
BEGIN
    fn_oid := to_regprocedure('lamina.compact_table(text)');
    ASSERT fn_oid IS NOT NULL, 'missing lamina.compact_table after 0.2.0->0.3.0 upgrade';
    ASSERT NOT has_function_privilege('public', fn_oid, 'EXECUTE');

    ret := lamina.compact_table('leg_c_uns');
    ASSERT ret = 10;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM leg_c_uns') q) = '10';

    ret := lamina.compact_table('leg_c_srt');
    ASSERT ret = 36;
    ASSERT (SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'leg_c_srt') = 1;
    ASSERT (SELECT q->>'k' FROM lamina.query('SELECT k FROM leg_c_srt ORDER BY k LIMIT 1') q) = '1';

    -- Legacy pre-0.3.0 regexp_replace_columns + byte_length_columns compacts cleanly!
    ret := lamina.compact_table('leg_c_rx');
    ASSERT ret = 50;
    p := lamina.profile_query('SELECT sum(octet_length(domain)) AS b, count(DISTINCT domain) AS d FROM leg_c_rx');
    ASSERT (p->'rows'->0->>'d')::int = 3;
    ASSERT (p->'rows'->0->>'b')::int = 50 * 13;
END $$;

ROLLBACK TO SAVEPOINT before_legacy_compact;
RELEASE SAVEPOINT before_legacy_compact;

-- 7. Error handling: missing table, invalid name, non-superuser rejection.
DO $$
DECLARE
    failed boolean;
BEGIN
    failed := false;
    BEGIN
        PERFORM lamina.compact_table('no_such_table');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%does not exist%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;

    failed := false;
    BEGIN
        PERFORM lamina.compact_table('InvalidName');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%compaction failed:%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;
END $$;

CREATE ROLE compact_unprivileged;
SET LOCAL ROLE compact_unprivileged;
DO $$
DECLARE
    failed boolean := false;
BEGIN
    BEGIN
        PERFORM lamina.compact_table('cmp_tx');
    EXCEPTION WHEN insufficient_privilege THEN
        failed := true;
    END;
    ASSERT failed, 'non-superuser compact_table must be rejected';
END $$;
RESET ROLE;

-- 8. Strided sampling (> SAMPLE_TARGET_ROWS = 1,048,576) + sparse non-null fallback.
SAVEPOINT sp_stride;
SET LOCAL lamina.frequency_column = 'tag';
SET LOCAL lamina.integer_frequency_columns = '["grp"]';
SET LOCAL lamina.frequent_text_lengths = '["rare_txt","tag"]';

CREATE TABLE cmp_stride_base (
    id bigint,
    grp integer,
    tag text,
    rare_txt text
);
INSERT INTO cmp_stride_base
SELECT
    i::bigint,
    (i % 10)::int,
    CASE WHEN i % 3 = 0 THEN 'hot_a' ELSE 'other_' || (i % 5)::text END,
    CASE WHEN i <= 10 THEN 'rare_' || i::text ELSE NULL END
FROM generate_series(1, 1100000) i;
SELECT lamina.convert_table_sorted('cmp_stride_base', 'cmp_stride', ARRAY['id']);
RESET ALL;

CREATE TABLE cmp_stride_stg AS
SELECT
    (1100000 + i)::bigint AS id,
    99::int AS grp,
    'hot_a'::text AS tag,
    NULL::text AS rare_txt
FROM generate_series(1, 1000) i;
SELECT lamina.append_table('cmp_stride_stg', 'cmp_stride');

DO $$
DECLARE
    ret bigint;
    p jsonb;
    seg_cnt bigint;
BEGIN
    ret := lamina.compact_table('cmp_stride');
    ASSERT ret = 1101000, format('expected 1101000 rows, got %s', ret);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_stride') = 1101000;
    SELECT count(*) INTO seg_cnt
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_stride';
    ASSERT seg_cnt = 9, format('expected 9 segments, got %s', seg_cnt);

    p := lamina.profile_query('SELECT tag, count(*) AS n FROM cmp_stride WHERE tag <> '''' GROUP BY tag ORDER BY n DESC, tag LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'frequency_summary', format('expected frequency_summary: %s', p);
    ASSERT (p->'rows'->0->>'tag') = 'hot_a' AND (p->'rows'->0->>'n')::bigint = 367666, format('unexpected FQC2 top: %s', p->'rows');

    p := lamina.profile_query('SELECT grp, count(*) AS n FROM cmp_stride GROUP BY grp ORDER BY n DESC, grp LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'integer_frequency_summary', format('expected IFN1: %s', p);

    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, count(rare_txt) AS rn FROM cmp_stride') q)
        = '{"n":1101000,"rn":10}'::jsonb;
    ASSERT (SELECT count(*) FROM lamina.query('SELECT rare_txt, count(*) AS n, min(tag) AS m FROM cmp_stride WHERE rare_txt IS NOT NULL GROUP BY rare_txt ORDER BY rare_txt LIMIT 3') q) = 3;
END $$;

DELETE FROM lamina.tables WHERE name = 'cmp_stride';
DROP TABLE IF EXISTS cmp_stride_base;
ROLLBACK TO SAVEPOINT sp_stride;
RELEASE SAVEPOINT sp_stride;

-- 9. Large Parquet footer (> 8192 bytes) fallback in append_table and compact_table.
SAVEPOINT sp_big_footer;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina VERSION '0.2.0';

SET LOCAL lamina.row_group_rows = 1024;
SET LOCAL lamina.bloom_columns = '["c1","c2","c3","c4","c5","c6","c7","c8"]';

CREATE TABLE cmp_big_footer_src AS
SELECT
    i::bigint AS c1,
    (i + 1)::bigint AS c2,
    (i + 2)::bigint AS c3,
    (i + 3)::bigint AS c4,
    (i + 4)::bigint AS c5,
    (i + 5)::bigint AS c6,
    (i + 6)::bigint AS c7,
    (i + 7)::bigint AS c8,
    't9_' || (i % 50)::text AS c9,
    't10_' || (i % 50)::text AS c10,
    't11_' || (i % 50)::text AS c11,
    't12_' || (i % 50)::text AS c12
FROM generate_series(1, 131072) i;
SELECT lamina.convert_table_sorted('cmp_big_footer_src', 'cmp_big_footer', ARRAY['c1']);
RESET ALL;

ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';

DO $$
DECLARE
    b bytea;
    footer_len bigint;
BEGIN
    SELECT substring(s.data FROM octet_length(s.data) - 7 FOR 4) INTO b
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id
    WHERE t.name = 'cmp_big_footer' AND s.ordinal = 0;
    footer_len := get_byte(b, 0)::bigint
        + get_byte(b, 1)::bigint * 256
        + get_byte(b, 2)::bigint * 65536
        + get_byte(b, 3)::bigint * 16777216;
    ASSERT footer_len > 8192, format('expected Parquet footer > 8192 bytes, got %s', footer_len);
END $$;

CREATE TABLE cmp_big_footer_stg AS
SELECT
    (131072 + i)::bigint AS c1,
    (i + 1)::bigint AS c2,
    (i + 2)::bigint AS c3,
    (i + 3)::bigint AS c4,
    (i + 4)::bigint AS c5,
    (i + 5)::bigint AS c6,
    (i + 6)::bigint AS c7,
    (i + 7)::bigint AS c8,
    's9_' || i::text AS c9,
    's10_' || i::text AS c10,
    's11_' || i::text AS c11,
    's12_' || i::text AS c12
FROM generate_series(1, 10) i;
SELECT lamina.append_table('cmp_big_footer_stg', 'cmp_big_footer');

DO $$
DECLARE ret bigint;
BEGIN
    ret := lamina.compact_table('cmp_big_footer');
    ASSERT ret = 131082, format('expected 131082 rows, got %s', ret);
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cmp_big_footer') q) = '131082';
END $$;

DELETE FROM lamina.tables WHERE name = 'cmp_big_footer';
DROP TABLE IF EXISTS cmp_big_footer_src;
ROLLBACK TO SAVEPOINT sp_big_footer;
RELEASE SAVEPOINT sp_big_footer;

-- 10. Unsorted multi-segment (>= 12 segments, > 131,072 rows) compaction preserves
-- numeric segment-ordinal order (past ordinal 10), min/max pruning, and summary fast paths.
SAVEPOINT sp_unsorted_multi;
SET LOCAL lamina.distinct_column = 'tag';
SET LOCAL lamina.frequency_column = 'tag';
SET LOCAL lamina.integer_frequency_columns = '["grp"]';

CREATE TABLE cmp_uns_multi_base AS
SELECT
    i::bigint AS id,
    (i % 5)::int AS grp,
    CASE WHEN i % 3 = 0 THEN 'hot_u' ELSE 'u_' || (i % 4)::text END AS tag
FROM generate_series(1, 150000) i;
SELECT lamina.convert_table('cmp_uns_multi_base', 'cmp_uns_multi');
RESET lamina.distinct_column;
RESET lamina.frequency_column;
RESET lamina.integer_frequency_columns;

DO $$
DECLARE
    step integer;
BEGIN
    FOR step IN 1..10 LOOP
        EXECUTE format(
            'CREATE TABLE cmp_uns_multi_stg_%s AS
             SELECT (150000 + (%s - 1) * 15000 + i)::bigint AS id,
                    ((150000 + (%s - 1) * 15000 + i) %% 5)::int AS grp,
                    CASE WHEN (150000 + (%s - 1) * 15000 + i) %% 3 = 0 THEN ''hot_u''
                         ELSE ''u_'' || ((150000 + (%s - 1) * 15000 + i) %% 4)::text END AS tag
             FROM generate_series(1, 15000) i',
            step, step, step, step, step
        );
        PERFORM lamina.append_table(format('cmp_uns_multi_stg_%s', step)::regclass, 'cmp_uns_multi');
    END LOOP;
END $$;

DO $$
DECLARE
    pre_ords integer[];
    post_ords integer[];
    ret bigint;
    p jsonb;
BEGIN
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO pre_ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_uns_multi';
    ASSERT array_length(pre_ords, 1) = 12 AND pre_ords[12] = 11,
        format('expected 12 pre-compaction segments 0..11, got %s', pre_ords);

    SET LOCAL lamina.memory_limit_mb = 8;
    ret := lamina.compact_table('cmp_uns_multi');
    RESET lamina.memory_limit_mb;
    ASSERT ret = 300000, format('expected 300000 compacted rows, got %s', ret);

    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO post_ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'cmp_uns_multi';
    ASSERT post_ords = ARRAY[0, 1, 2], format('expected [0, 1, 2] after compaction, got %s', post_ords);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'cmp_uns_multi') = 300000;
    ASSERT (SELECT q FROM lamina.query('SELECT count(*) AS n, sum(id) AS s FROM cmp_uns_multi') q)
        = '{"n":300000,"s":45000150000}'::jsonb;

    -- Parquet min/max pruning on tail range must touch only segment 2 (read_requests <= 2).
    p := lamina.profile_query('SELECT count(*) AS n FROM cmp_uns_multi WHERE id BETWEEN 290000 AND 291000');
    ASSERT p->'rows' = '[{"n":1001}]'::jsonb, format('unexpected range_filter rows: %s', p->'rows');
    ASSERT (p->>'read_requests')::bigint <= 2,
        format('expected min/max pruning read_requests <= 2 after unsorted compaction, got %s', p);

    -- Summary fast paths remain active and exact on unsorted compacted tables.
    p := lamina.profile_query('SELECT tag, count(*) AS n FROM cmp_uns_multi WHERE tag <> '''' GROUP BY tag ORDER BY n DESC, tag LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'frequency_summary', format('expected FQC2: %s', p);
    ASSERT (p->'rows'->0->>'tag') = 'hot_u' AND (p->'rows'->0->>'n')::bigint = 100000, format('unexpected FQC2 rows: %s', p->'rows');

    p := lamina.profile_query('SELECT grp, count(*) AS n FROM cmp_uns_multi GROUP BY grp ORDER BY n DESC, grp LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'integer_frequency_summary', format('expected IFN1: %s', p);
    ASSERT (p->'rows'->0->>'n')::bigint = 60000, format('unexpected IFN1 rows: %s', p->'rows');

    p := lamina.profile_query('SELECT count(DISTINCT tag) AS n FROM cmp_uns_multi');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected sealed_distinct: %s', p);
    ASSERT (p->'rows'->0->>'n')::bigint = 5, format('unexpected distinct tag count: %s', p->'rows');
END $$;

DELETE FROM lamina.tables WHERE name = 'cmp_uns_multi';
DROP TABLE IF EXISTS cmp_uns_multi_base;
ROLLBACK TO SAVEPOINT sp_unsorted_multi;
RELEASE SAVEPOINT sp_unsorted_multi;

ROLLBACK;

SELECT 'compaction tests passed' AS result;
