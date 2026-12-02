\set ON_ERROR_STOP on

-- All append SQL integration tests run inside a transaction so existing
-- fixtures (events, sorted_events) remain intact for recovery-test.sh.
BEGIN;

-- 1. Cleanup modes: 2-arg default ('drop'), explicit 'DROP', 'TRUNCATE' reuse, 'Keep'.
CREATE TABLE app_base (id bigint, tag text);
INSERT INTO app_base VALUES (1, 'a'), (2, 'b');
SELECT lamina.convert_table('app_base', 'app_cleanup');

CREATE TABLE stg_drop_default (id bigint, tag text);
INSERT INTO stg_drop_default VALUES (3, 'c');
SELECT lamina.append_table('stg_drop_default', 'app_cleanup');
DO $$ BEGIN
    ASSERT to_regclass('stg_drop_default') IS NULL, 'default cleanup should drop staging table';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'app_cleanup') = 3;
END $$;

CREATE TABLE stg_drop_case (id bigint, tag text);
INSERT INTO stg_drop_case VALUES (4, 'd');
SELECT lamina.append_table('stg_drop_case', 'app_cleanup', 'DrOp');
DO $$ BEGIN
    ASSERT to_regclass('stg_drop_case') IS NULL;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'app_cleanup') = 4;
END $$;

CREATE TABLE stg_trunc (id bigint, tag text);
INSERT INTO stg_trunc VALUES (5, 'e'), (6, 'f');
SELECT lamina.append_table('stg_trunc', 'app_cleanup', 'TRUNCATE');
DO $$ BEGIN
    ASSERT to_regclass('stg_trunc') IS NOT NULL, 'truncate must keep staging table';
    ASSERT (SELECT count(*) FROM stg_trunc) = 0, 'truncate must empty staging table';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'app_cleanup') = 6;
END $$;

-- Reuse truncated staging table in a second cycle with 'Keep'.
INSERT INTO stg_trunc VALUES (7, 'g');
SELECT lamina.append_table('stg_trunc', 'app_cleanup', 'KeEp');
DO $$
DECLARE
    ords integer[];
BEGIN
    ASSERT (SELECT count(*) FROM stg_trunc) = 1, 'keep must preserve staging rows';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'app_cleanup') = 7;
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'app_cleanup';
    ASSERT ords = ARRAY[0, 1, 2, 3, 4], format('unexpected ordinals: %s', ords);
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM app_cleanup') q) = '7';
END $$;

-- 2. Stored sort_keys, derived columns (regexp_replace + byte_length), writer configs,
--    AND all 9 summary types + lexical::First across small + multi-segment (>131072) appends.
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

CREATE TABLE rich_app_base (
    id bigint,
    uid bigint,
    grp integer,
    ts timestamp,
    url varchar(128),
    raw text
);
INSERT INTO rich_app_base
SELECT
    i::bigint,
    (i % 50)::bigint,
    (i % 5)::int,
    timestamp '2026-01-01 00:00:00' + (i * interval '1 second'),
    CASE WHEN i % 19 = 0 THEN ''
         WHEN i % 7 = 0 THEN 'https://gamma.example/p'
         WHEN i % 3 = 0 THEN 'https://beta.example/p'
         ELSE 'https://alpha.example/p' END,
    CASE WHEN i % 23 = 0 THEN NULL WHEN i % 13 = 0 THEN '' ELSE 'payload_' || (i % 11)::text END
FROM generate_series(1, 5000) i;

CREATE TABLE rich_app_expected AS TABLE rich_app_base;
SELECT lamina.convert_table_sorted('rich_app_base', 'rich_app', ARRAY['domain', 'id']);

-- Reset all session GUCs before appending to prove stored TableConfig + sort_keys apply automatically.
RESET ALL;

-- Small append (1000 rows) + multi-segment append (132000 rows > 131072).
CREATE TABLE rich_app_stg1 AS
SELECT
    (5000 + i)::bigint AS id,
    (i % 70)::bigint AS uid,
    (i % 7)::int AS grp,
    timestamp '2026-01-02 00:00:00' + (i * interval '1 second') AS ts,
    CASE WHEN i % 17 = 0 THEN ''
         WHEN i % 2 = 0 THEN 'https://alpha.example/q'
         ELSE 'https://delta.example/q' END::varchar(128) AS url,
    CASE WHEN i % 11 = 0 THEN '' ELSE 'extra_' || (i % 9)::text END AS raw
FROM generate_series(1, 1000) i;
INSERT INTO rich_app_expected SELECT * FROM rich_app_stg1;
SELECT lamina.append_table('rich_app_stg1', 'rich_app');

CREATE TABLE rich_app_stg2 AS
SELECT
    (6000 + i)::bigint AS id,
    (i % 80)::bigint AS uid,
    (i % 6)::int AS grp,
    timestamp '2026-01-03 00:00:00' + (i * interval '1 second') AS ts,
    CASE WHEN i % 29 = 0 THEN ''
         WHEN i % 5 = 0 THEN 'https://beta.example/r'
         ELSE 'https://alpha.example/r' END::varchar(128) AS url,
    'bulk_' || (i % 10)::text AS raw
FROM generate_series(1, 132000) i;
INSERT INTO rich_app_expected SELECT * FROM rich_app_stg2;
SELECT lamina.append_table('rich_app_stg2', 'rich_app');

DO $$
DECLARE
    ords integer[];
    p jsonb;
    expected jsonb;
    actual jsonb;
BEGIN
    SELECT array_agg(s.ordinal ORDER BY s.ordinal) INTO ords
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rich_app';
    -- seg 0 (5000), seg 1 (1000), seg 2 (131072), seg 3 (928) -> [0, 1, 2, 3]
    ASSERT ords = ARRAY[0, 1, 2, 3], format('unexpected rich_app ordinals: %s', ords);
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'rich_app') = 138000;

    -- FQC2 frequency_summary + lexical::First
    p := lamina.profile_query('SELECT domain, count(*) AS n FROM rich_app WHERE domain <> '''' GROUP BY domain ORDER BY n DESC, domain LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'frequency_summary', format('expected FQC2 fast path, got %s', p);
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT domain, count(*)::bigint AS n
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain FROM rich_app_expected) s
        WHERE domain <> ''
        GROUP BY domain ORDER BY n DESC, domain COLLATE "C" LIMIT 2
    ) t;
    ASSERT (p->'rows') = expected, format('FQC2 mismatch: %s vs %s', p->'rows', expected);

    p := lamina.profile_query('SELECT domain FROM rich_app WHERE domain <> '''' ORDER BY domain LIMIT 2');
    ASSERT (p->'exact_top_count'->>'strategy') = 'ordered_text_summary', format('expected lexical::First fast path, got %s', p);

    -- LAMFSET1 frequency distinct sets
    p := lamina.profile_query('SELECT domain, count(DISTINCT uid) AS d FROM rich_app WHERE domain <> '''' GROUP BY domain ORDER BY d DESC, domain LIMIT 2');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT domain, count(DISTINCT uid)::bigint AS d
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, uid FROM rich_app_expected) s
        WHERE domain <> ''
        GROUP BY domain ORDER BY d DESC, domain COLLATE "C" LIMIT 2
    ) t;
    ASSERT (p->'rows') = expected, format('LAMFSET1 mismatch: %s vs %s', p->'rows', expected);

    -- OPX1 ordered_prefix
    p := lamina.profile_query('SELECT domain FROM rich_app ORDER BY ts, domain LIMIT 5');
    ASSERT (p->'cache_usage'->>'ordered_prefix')::boolean, format('expected OPX1 fast path, got %s', p);
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain
        FROM (SELECT ts, regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain FROM rich_app_expected) s
        ORDER BY ts ASC NULLS LAST, domain COLLATE "C" ASC NULLS LAST LIMIT 5
    ) t;
    ASSERT (p->'rows') = expected;

    -- LAMSTR01 sorted text distinct fallback (must fall back safely and return exact distinct count!)
    p := lamina.profile_query('SELECT count(DISTINCT domain) AS n FROM rich_app');
    ASSERT NOT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSTR01 fallback after append, got %s', p);
    SELECT jsonb_build_array(jsonb_build_object('n', count(DISTINCT regexp_replace(url, '^https?://([^/]+)/.*$', '\1'))))
    INTO expected FROM rich_app_expected;
    ASSERT (p->'rows') = expected, format('LAMSTR01 distinct count mismatch: %s vs %s', p->'rows', expected);

    -- IFN1 / IFP1 safe fallback (both integer_frequency_columns slots)
    p := lamina.profile_query('SELECT grp, count(*) AS n FROM rich_app GROUP BY grp ORDER BY n DESC, grp LIMIT 3');
    ASSERT COALESCE(p->'exact_top_count'->>'strategy', '') <> 'integer_frequency_summary',
        format('expected IFN1 fallback after append, got %s', p);
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, count(*)::bigint AS n FROM rich_app_expected GROUP BY grp ORDER BY n DESC, grp LIMIT 3
    ) t;
    ASSERT (p->'rows') = expected;

    p := lamina.profile_query('SELECT sum(id) AS s, count(id) AS c FROM rich_app');
    SELECT jsonb_build_array(jsonb_build_object('s', sum(id), 'c', count(id))) INTO expected FROM rich_app_expected;
    ASSERT (p->'rows') = expected;

    -- LAMGLEN1/2 grouped byte lengths + byte_length_columns rewrite
    p := lamina.profile_query('SELECT grp, sum(octet_length(domain)) AS b FROM rich_app WHERE domain <> '''' GROUP BY grp ORDER BY grp');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, sum(octet_length(regexp_replace(url, '^https?://([^/]+)/.*$', '\1')))::bigint AS b
        FROM rich_app_expected WHERE regexp_replace(url, '^https?://([^/]+)/.*$', '\1') <> ''
        GROUP BY grp ORDER BY grp
    ) t;
    ASSERT (p->'rows') = expected;

    -- LAMTLEN1 frequent_text_lengths
    p := lamina.profile_query('SELECT domain, count(*) AS n, min(raw) AS m FROM rich_app WHERE raw <> '''' GROUP BY domain HAVING count(*) > 500 ORDER BY domain');
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain, count(*)::bigint AS n, min(raw COLLATE "C") AS m
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, raw FROM rich_app_expected) s
        WHERE raw <> ''
        GROUP BY domain HAVING count(*) > 500 ORDER BY domain COLLATE "C" NULLS LAST
    ) t;
    ASSERT (p->'rows') = expected, format('LAMTLEN1 mismatch: %s vs %s', p->'rows', expected);

    -- LMPAIR01 grouped_distinct_pairs
    p := lamina.profile_query('SELECT grp, count(DISTINCT uid) AS d FROM rich_app GROUP BY grp ORDER BY grp');
    SELECT jsonb_agg(t) INTO expected FROM (
        SELECT grp, count(DISTINCT uid)::bigint AS d FROM rich_app_expected GROUP BY grp ORDER BY grp
    ) t;
    ASSERT (p->'rows') = expected;

    -- Stored sort_keys ordering check across overlapping appended segments
    SELECT jsonb_agg(q) INTO actual FROM lamina.query('SELECT domain, id FROM rich_app ORDER BY domain ASC NULLS LAST, id ASC NULLS LAST LIMIT 20') q;
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(t))) INTO expected FROM (
        SELECT domain, id
        FROM (SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS domain, id FROM rich_app_expected) s
        ORDER BY domain COLLATE "C" ASC NULLS LAST, id ASC NULLS LAST LIMIT 20
    ) t;
    ASSERT actual = expected, format('sorted scan mismatch: %s vs %s', actual, expected);
END $$;

-- 3. LAMSRUN1 (integer sort_key) disjoint, boundary-touching, and overlapping appends + LMIS0001.
SET LOCAL lamina.distinct_column = 'k';
CREATE TABLE run_int_base AS SELECT i AS k FROM generate_series(1, 50) i;
SELECT lamina.convert_table_sorted('run_int_base', 'run_int_tbl', ARRAY['k']);
RESET lamina.distinct_column;

-- Disjoint increasing: [1..50] + [100..150] -> sealed_distinct=true, count=101
CREATE TABLE run_int_s1 AS SELECT i AS k FROM generate_series(100, 150) i;
SELECT lamina.append_table('run_int_s1', 'run_int_tbl');
DO $$ DECLARE p jsonb; BEGIN
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM run_int_tbl');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSRUN1 disjoint fast path: %s', p);
    ASSERT (p->'rows'->0->>'n')::int = 101;
END $$;

-- Boundary-touching: + [150..200] -> sealed_distinct=true, count=151
CREATE TABLE run_int_s2 AS SELECT i AS k FROM generate_series(150, 200) i;
SELECT lamina.append_table('run_int_s2', 'run_int_tbl');
DO $$ DECLARE p jsonb; BEGIN
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM run_int_tbl');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSRUN1 touching fast path: %s', p);
    ASSERT (p->'rows'->0->>'n')::int = 151;
END $$;

-- Overlapping: + [25..75] -> sealed_distinct=false fallback, exact count=176
CREATE TABLE run_int_s3 AS SELECT i AS k FROM generate_series(25, 75) i;
SELECT lamina.append_table('run_int_s3', 'run_int_tbl');
DO $$ DECLARE p jsonb; BEGIN
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM run_int_tbl');
    ASSERT NOT (p->'cache_usage'->>'sealed_distinct')::boolean, format('expected LAMSRUN1 overlap fallback: %s', p);
    ASSERT (p->'rows'->0->>'n')::int = 176;
END $$;

-- Unsorted table with LMIS0001 distinct_column
SET LOCAL lamina.distinct_column = 'k';
CREATE TABLE uns_int_base AS SELECT i AS k FROM generate_series(1, 20) i;
SELECT lamina.convert_table('uns_int_base', 'uns_int_tbl');
RESET lamina.distinct_column;
CREATE TABLE uns_int_stg AS SELECT i AS k FROM generate_series(15, 30) i;
SELECT lamina.append_table('uns_int_stg', 'uns_int_tbl');
DO $$ DECLARE p jsonb; BEGIN
    p := lamina.profile_query('SELECT count(DISTINCT k) AS n FROM uns_int_tbl');
    ASSERT (p->'cache_usage'->>'sealed_distinct')::boolean;
    ASSERT (p->'rows'->0->>'n')::int = 30;
END $$;

-- 4. 0-row staging into non-empty dest, and non-empty staging into 0-row dest.
SET LOCAL lamina.integer_frequency_column = 'k';
SET LOCAL lamina.frequency_column = 'w';
SET LOCAL lamina.frequent_text_lengths = '["w","v"]';
CREATE TABLE z_nonempty_src (k integer, w text, v text);
INSERT INTO z_nonempty_src VALUES (1, 'aa', 'hello'), (2, 'bb', 'world');
SELECT lamina.convert_table_sorted('z_nonempty_src', 'z_nonempty', ARRAY['w']);

CREATE TABLE z_empty_stg (k integer, w text, v text);
SELECT lamina.append_table('z_empty_stg', 'z_nonempty');
DO $$ DECLARE p jsonb; BEGIN
    ASSERT to_regclass('z_empty_stg') IS NULL;
    ASSERT (SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'z_nonempty') = 1;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'z_nonempty') = 2;
    -- Verify IFN1 was NOT invalidated by 0-row append.
    p := lamina.profile_query('SELECT k, count(*) AS n FROM z_nonempty GROUP BY k ORDER BY n DESC, k LIMIT 1');
    ASSERT (p->'exact_top_count'->>'strategy') = 'integer_frequency_summary';
END $$;

CREATE TABLE z_empty_base (k integer, w text, v text);
SELECT lamina.convert_table_sorted('z_empty_base', 'z_empty_dest', ARRAY['w']);
RESET lamina.integer_frequency_column;
RESET lamina.frequency_column;
RESET lamina.frequent_text_lengths;

CREATE TABLE z_nonempty_stg (k integer, w text, v text);
INSERT INTO z_nonempty_stg VALUES (10, 'zeta', 'x'), (20, 'alpha', 'yy');
SELECT lamina.append_table('z_nonempty_stg', 'z_empty_dest');
DO $$ DECLARE p jsonb; BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'z_empty_dest') = 2;
    ASSERT (SELECT array_agg(s.ordinal ORDER BY s.ordinal) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'z_empty_dest') = ARRAY[0, 1];
    p := lamina.profile_query('SELECT w FROM z_empty_dest WHERE w <> '''' ORDER BY w LIMIT 1');
    ASSERT (p->'exact_top_count'->>'strategy') = 'ordered_text_summary';
    ASSERT (p->'rows') = '[{"w":"alpha"}]'::jsonb;
    p := lamina.profile_query('SELECT w, count(*) AS n FROM z_empty_dest WHERE w <> '''' GROUP BY w ORDER BY n DESC, w LIMIT 2');
    ASSERT (p->'rows') = '[{"w":"alpha","n":1},{"w":"zeta","n":1}]'::jsonb;
END $$;

-- 5. Overlapping sort-key queries, DataFusion NULLS LAST multi-file-group guard, and cache invalidation.
CREATE TABLE null_guard_base (k integer, tag text);
INSERT INTO null_guard_base SELECT i, 'seg0' FROM generate_series(1, 100) i;
INSERT INTO null_guard_base VALUES (NULL, 'seg0_null1'), (NULL, 'seg0_null2');
SELECT lamina.convert_table_sorted('null_guard_base', 'null_guard', ARRAY['k']);

CREATE TABLE null_guard_stg (k integer, tag text);
INSERT INTO null_guard_stg SELECT i, 'seg1' FROM generate_series(101, 200) i;
SELECT lamina.append_table('null_guard_stg', 'null_guard');

DO $$
DECLARE
    rows_w1 jsonb;
    rows_w4 jsonb;
    rows_off jsonb;
    plan_w1 text;
BEGIN
    SET LOCAL lamina.profile_execution = on;
    SET LOCAL lamina.query_workers = 1;
    SET LOCAL lamina.use_file_ordering = on;
    SELECT (lamina.profile_query('SELECT k FROM null_guard ORDER BY k ASC NULLS LAST LIMIT 1000')) INTO rows_w1;
    plan_w1 := rows_w1->>'execution_plan';
    ASSERT plan_w1 LIKE '%SortExec:%', format('expected SortExec guard when non-last segment has NULLs under workers=1: %s', plan_w1);

    SET LOCAL lamina.query_workers = 4;
    rows_w4 := lamina.profile_query('SELECT k FROM null_guard ORDER BY k ASC NULLS LAST LIMIT 1000');

    SET LOCAL lamina.use_file_ordering = off;
    rows_off := lamina.profile_query('SELECT k FROM null_guard ORDER BY k ASC NULLS LAST LIMIT 1000');

    ASSERT (rows_w1->'rows') = (rows_off->'rows'), format('workers=1 NULLS LAST order mismatch: %s vs %s', rows_w1->'rows', rows_off->'rows');
    ASSERT (rows_w4->'rows') = (rows_off->'rows'), format('workers=4 NULLS LAST order mismatch: %s vs %s', rows_w4->'rows', rows_off->'rows');
    -- Last two elements must be the NULLs from seg0, NOT before 101..200!
    ASSERT (rows_w1->'rows'->199->>'k')::int = 200;
    ASSERT NOT ((rows_w1->'rows'->200) ? 'k');
    ASSERT NOT ((rows_w1->'rows'->201) ? 'k');
END $$;
RESET lamina.profile_execution;
RESET lamina.query_workers;
RESET lamina.use_file_ordering;

-- 2-column sort key where k1 ties across boundary and seg0 has k2 = NULL.
CREATE TABLE null_guard2_base (k1 integer, k2 integer, tag text);
INSERT INTO null_guard2_base VALUES (1, 10, 'seg0_a'), (1, NULL, 'seg0_null');
SELECT lamina.convert_table_sorted('null_guard2_base', 'null_guard2', ARRAY['k1', 'k2']);
CREATE TABLE null_guard2_stg (k1 integer, k2 integer, tag text);
INSERT INTO null_guard2_stg VALUES (1, 20, 'seg1_b');
SELECT lamina.append_table('null_guard2_stg', 'null_guard2');
DO $$
DECLARE
    rows_w1 jsonb;
BEGIN
    SET LOCAL lamina.query_workers = 1;
    SELECT jsonb_agg(q) INTO rows_w1
    FROM lamina.query('SELECT k1, k2, tag FROM null_guard2 ORDER BY k1 ASC NULLS LAST, k2 ASC NULLS LAST LIMIT 10') q;
    ASSERT rows_w1 = '[{"k1":1,"k2":10,"tag":"seg0_a"},{"k1":1,"k2":20,"tag":"seg1_b"},{"k1":1,"tag":"seg0_null"}]'::jsonb,
        format('2-key NULLS LAST guard mismatch: %s', rows_w1);
END $$;
RESET lamina.query_workers;

-- Verify zero-overhead on convert_table_sorted (NULLs only in final segment) even with query_workers = 1!
CREATE TABLE steady_null_src AS
SELECT CASE WHEN i > 200 THEN NULL ELSE i END AS k, i AS id FROM generate_series(1, 220) i;
SELECT lamina.convert_table_sorted('steady_null_src', 'steady_null', ARRAY['k']);
DO $$
DECLARE
    plan text;
BEGIN
    SET LOCAL lamina.query_workers = 1;
    SELECT string_agg(q->>'plan', E'\n') INTO plan
    FROM lamina.query('EXPLAIN SELECT k FROM steady_null ORDER BY k ASC NULLS LAST LIMIT 10') q;
    ASSERT plan NOT LIKE '%SortExec:%', format('unexpected SortExec on steady-state sorted table: %s', plan);
END $$;
RESET lamina.query_workers;

-- Cache invalidation across all caches after append_table + 5 overlapping segments (> query_workers = 4).
CREATE TABLE ov_base AS SELECT i AS k, 's0'::text AS src FROM generate_series(1, 500) i;
SELECT lamina.convert_table_sorted('ov_base', 'ov_tbl', ARRAY['k']);

DO $$
DECLARE
    p jsonb;
BEGIN
    SET LOCAL lamina.metadata_cache = on;
    SET LOCAL lamina.plan_cache = on;
    SET LOCAL lamina.physical_plan_cache = on;
    SET LOCAL lamina.condition_cache = on;
    SET LOCAL lamina.row_selection_cache = on;

    -- Warm all caches before append.
    p := lamina.profile_query('SELECT count(*) AS n FROM ov_tbl WHERE k = 250');
    ASSERT (p->'rows'->0->>'n')::int = 1;
    p := lamina.profile_query('SELECT count(*) AS n FROM ov_tbl WHERE k = 250');
    ASSERT (p->>'plan_cache_hit')::boolean;
END $$;

CREATE TABLE ov_s1 AS SELECT i AS k, 's1'::text AS src FROM generate_series(100, 400) i;
SELECT lamina.append_table('ov_s1', 'ov_tbl');
CREATE TABLE ov_s2 AS SELECT i AS k, 's2'::text AS src FROM generate_series(150, 350) i;
SELECT lamina.append_table('ov_s2', 'ov_tbl');
CREATE TABLE ov_s3 AS SELECT i AS k, 's3'::text AS src FROM generate_series(200, 300) i;
SELECT lamina.append_table('ov_s3', 'ov_tbl');
CREATE TABLE ov_s4 AS SELECT i AS k, 's4'::text AS src FROM generate_series(240, 260) i;
SELECT lamina.append_table('ov_s4', 'ov_tbl');

DO $$
DECLARE
    p jsonb;
    asc_on jsonb;
    asc_off jsonb;
    desc_on jsonb;
    desc_off jsonb;
BEGIN
    SET LOCAL lamina.metadata_cache = on;
    SET LOCAL lamina.plan_cache = on;
    SET LOCAL lamina.physical_plan_cache = on;
    SET LOCAL lamina.condition_cache = on;
    SET LOCAL lamina.row_selection_cache = on;

    -- Same query must immediately reflect all 5 segments (no stale cache hit!).
    p := lamina.profile_query('SELECT count(*) AS n FROM ov_tbl WHERE k = 250');
    ASSERT NOT (p->>'plan_cache_hit')::boolean, 'plan cache should invalidate after append';
    ASSERT (p->'rows'->0->>'n')::int = 5, format('expected 5 matching rows after appends, got %s', p->'rows');

    SELECT jsonb_agg(q) INTO asc_on FROM lamina.query('SELECT k, src FROM ov_tbl ORDER BY k ASC NULLS LAST, src ASC NULLS LAST LIMIT 15') q;
    SELECT jsonb_agg(q) INTO desc_on FROM lamina.query('SELECT k, src FROM ov_tbl ORDER BY k DESC NULLS LAST, src DESC NULLS LAST LIMIT 15') q;
    SET LOCAL lamina.use_file_ordering = off;
    SELECT jsonb_agg(q) INTO asc_off FROM lamina.query('SELECT k, src FROM ov_tbl ORDER BY k ASC NULLS LAST, src ASC NULLS LAST LIMIT 15') q;
    SELECT jsonb_agg(q) INTO desc_off FROM lamina.query('SELECT k, src FROM ov_tbl ORDER BY k DESC NULLS LAST, src DESC NULLS LAST LIMIT 15') q;
    ASSERT asc_on = asc_off, 'overlapping ASC LIMIT mismatch';
    ASSERT desc_on = desc_off, 'overlapping DESC LIMIT mismatch';
    ASSERT (SELECT q FROM lamina.query('SELECT min(k) AS lo, max(k) AS hi FROM ov_tbl') q) = '{"lo":1,"hi":500}'::jsonb;
END $$;
RESET ALL;

-- 6. Schema mismatch & error atomicity + non-superuser rejection.
CREATE TABLE val_base (a integer, b text, dropped_col boolean, c bigint);
ALTER TABLE val_base DROP COLUMN dropped_col;
INSERT INTO val_base VALUES (1, 'ok', 100);
SELECT lamina.convert_table('val_base', 'val_dest');

-- Matching source with a DIFFERENT dropped column must SUCCEED (dropped columns ignored).
CREATE TABLE stg_dropped_ok (dead integer, a integer, b text, c bigint);
ALTER TABLE stg_dropped_ok DROP COLUMN dead;
INSERT INTO stg_dropped_ok VALUES (2, 'ok2', 200);
SELECT lamina.append_table('stg_dropped_ok', 'val_dest');
DO $$
DECLARE
    tbl_rows bigint;
    seg_cnt bigint;
    seg_max int;
    failed boolean;
    v_oid oid;
BEGIN
    tbl_rows := (SELECT row_count FROM lamina.tables WHERE name = 'val_dest');
    ASSERT tbl_rows = 2;
    SELECT count(*), max(ordinal) INTO seg_cnt, seg_max
    FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'val_dest';
    ASSERT seg_cnt = 2 AND seg_max = 1;

    -- Helper cases creating invalid staging tables:
    CREATE TABLE stg_extra (a integer, b text, c bigint, d integer);
    INSERT INTO stg_extra VALUES (3, 'x', 300, 1);

    CREATE TABLE stg_missing (a integer, b text);
    INSERT INTO stg_missing VALUES (3, 'x');

    CREATE TABLE stg_reorder (b text, a integer, c bigint);
    INSERT INTO stg_reorder VALUES ('x', 3, 300);

    CREATE TABLE stg_rename (a integer, b_renamed text, c bigint);
    INSERT INTO stg_rename VALUES (3, 'x', 300);

    CREATE TABLE stg_int_widened (a bigint, b text, c bigint);
    INSERT INTO stg_int_widened VALUES (3, 'x', 300);

    CREATE TABLE stg_varchar (a integer, b varchar(32), c bigint);
    INSERT INTO stg_varchar VALUES (3, 'x', 300);

    CREATE VIEW stg_view AS SELECT 3 AS a, 'x'::text AS b, 300::bigint AS c;
    CREATE UNLOGGED TABLE stg_unlogged (a integer, b text, c bigint);
    CREATE TABLE stg_part (a integer, b text, c bigint) PARTITION BY RANGE (a);
    CREATE TEMP TABLE stg_tmp (a integer, b text, c bigint);

    CREATE TABLE stg_dep (a integer, b text, c bigint);
    INSERT INTO stg_dep VALUES (3, 'x', 300);
    CREATE VIEW stg_dep_view AS SELECT * FROM stg_dep;

    FOREACH v_oid IN ARRAY ARRAY[
        'stg_extra'::regclass,
        'stg_missing'::regclass,
        'stg_reorder'::regclass,
        'stg_rename'::regclass,
        'stg_int_widened'::regclass,
        'stg_varchar'::regclass,
        'stg_view'::regclass,
        'stg_unlogged'::regclass,
        'stg_part'::regclass,
        'stg_tmp'::regclass
    ] LOOP
        failed := false;
        BEGIN
            PERFORM lamina.append_table(v_oid, 'val_dest', 'drop');
        EXCEPTION WHEN OTHERS THEN
            IF SQLERRM NOT LIKE '%append failed:%' THEN RAISE; END IF;
            failed := true;
        END;
        ASSERT failed, format('expected failure for %s', v_oid::text);
    END LOOP;

    -- Invalid cleanup mode, missing destination, and dependent view on drop:
    failed := false;
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'val_dest', 'delete');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%cleanup mode%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;

    failed := false;
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'val_dest', '');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%cleanup mode%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;

    failed := false;
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'val_dest', ' drop');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%cleanup mode%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;

    failed := false;
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'no_such_dest', 'drop');
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM NOT LIKE '%does not exist%' THEN RAISE; END IF;
        failed := true;
    END;
    ASSERT failed;

    failed := false;
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'val_dest', 'drop');
    EXCEPTION WHEN dependent_objects_still_exist THEN failed := true; END;
    ASSERT failed;

    -- Verify atomicity: val_dest and all staging tables remain untouched.
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'val_dest') = 2;
    ASSERT (SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'val_dest') = 2;
    ASSERT (SELECT count(*) FROM stg_dep) = 1;
    ASSERT (SELECT count(*) FROM stg_extra) = 1;
    ASSERT (SELECT count(*) FROM stg_varchar) = 1;
END $$;

-- Actively attached source heap must be rejected by append_table (all cleanup modes),
-- and allowed only after detach_staging_table.
CREATE TABLE attached_src (id bigint, label text);
INSERT INTO attached_src VALUES (1, 'init-a'), (2, 'init-b');
SELECT lamina.convert_table('attached_src', 'attached_col');

CREATE TABLE other_src (id bigint, label text);
INSERT INTO other_src VALUES (10, 'other-init');
SELECT lamina.convert_table('other_src', 'other_col');

SET LOCAL lamina.ingest_batch_rows = -1;
INSERT INTO attached_src VALUES (3, 'live-c');

DO $$
DECLARE
    mode text;
    failed boolean;
BEGIN
    FOREACH mode IN ARRAY ARRAY['drop', 'truncate', 'keep'] LOOP
        failed := false;
        BEGIN
            PERFORM lamina.append_table('attached_src', 'attached_col', mode);
        EXCEPTION WHEN OTHERS THEN
            IF SQLERRM NOT LIKE '%actively attached%' THEN RAISE; END IF;
            failed := true;
        END;
        ASSERT failed, format('expected append_table rejection for attached_src with cleanup=%s', mode);
    END LOOP;

    -- Also reject destructive cleanup when source is actively attached to a different lamina table.
    FOREACH mode IN ARRAY ARRAY['drop', 'truncate'] LOOP
        failed := false;
        BEGIN
            PERFORM lamina.append_table('attached_src', 'other_col', mode);
        EXCEPTION WHEN OTHERS THEN
            IF SQLERRM NOT LIKE '%actively attached to another%' THEN RAISE; END IF;
            failed := true;
        END;
        ASSERT failed, format('expected cross-table rejection for cleanup=%s', mode);
    END LOOP;

    -- Counts and source heap remain completely intact.
    ASSERT to_regclass('attached_src') IS NOT NULL;
    ASSERT (SELECT count(*) FROM attached_src) = 3;
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'attached_col') = 2;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM attached_col') q) = '3';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'other_col') = 1;
END $$;

-- Once detached, append_table works cleanly without double-counting prior attached rows.
SELECT lamina.detach_staging_table('attached_src', 'attached_col');
SELECT lamina.flush_table('attached_col');
CREATE TABLE attached_extra_stg (id bigint, label text);
INSERT INTO attached_extra_stg VALUES (4, 'extra-d');
SELECT lamina.append_table('attached_extra_stg', 'attached_col', 'drop');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM attached_col') q) = '4';
END $$;
RESET lamina.ingest_batch_rows;

-- Non-superuser rejection
CREATE ROLE append_unprivileged;
SET LOCAL ROLE append_unprivileged;
DO $$
DECLARE
    failed boolean := false;
BEGIN
    BEGIN
        PERFORM lamina.append_table('stg_dep', 'val_dest');
    EXCEPTION WHEN insufficient_privilege THEN
        failed := true;
    END;
    ASSERT failed, 'non-superuser append_table must be rejected';
END $$;
RESET ROLE;

ROLLBACK;

SELECT 'append tests passed' AS result;
