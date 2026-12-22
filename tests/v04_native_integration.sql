\set ON_ERROR_STOP on

CREATE EXTENSION pg_lamina;

CREATE TABLE src_events (
    id bigint,
    counter_id integer,
    region_id integer,
    event_date date,
    event_time timestamp,
    phrase text,
    url text,
    amount double precision
);

-- Transactional rollback must discard uncommitted native ingest
BEGIN;
SELECT lamina.ingest_parquet(:'events_parquet', 'rolled_back_events', NULL, 'src_events'::regclass);
ROLLBACK;

DO $$ BEGIN
    ASSERT NOT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'rolled_back_events'),
        'rolled back table should not exist';
END $$;

-- Unsorted native Format v2 ingest + core SQL queries
SELECT lamina.ingest_parquet(:'events_parquet', 'events', NULL, 'src_events'::regclass);

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM events') q) = '4',
        'count(*) mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(id) AS s FROM events') q) = '10',
        'sum(id) zone-map metadata mismatch';
    ASSERT (SELECT q->>'d' FROM lamina.query('SELECT count(distinct region_id) AS d FROM events') q) = '2',
        'count(distinct) mismatch';
    ASSERT (SELECT q->>'c' FROM lamina.query('SELECT count(*) AS c FROM events WHERE url LIKE ''%google%''') q) = '1',
        'SIMD LIKE mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT phrase, count(*) AS c FROM events WHERE phrase <> '''' GROUP BY phrase ORDER BY c DESC LIMIT 2') q) = 2,
        'GROUP BY ORDER BY LIMIT mismatch';
    ASSERT (SELECT q->>'phrase' FROM lamina.query('SELECT phrase FROM events WHERE phrase <> '''' ORDER BY phrase ASC LIMIT 1') q) = 'postgres',
        'ORDER BY ASC LIMIT mismatch';
    ASSERT (SELECT (lamina.profile_query('SELECT count(*) AS n FROM events')->>'engine')) = 'native_v2',
        'profile_query engine mismatch';
END $$;

-- Sorted native Format v2 ingest + zone-map pruning + HAVING + AVG(length(...))
SELECT lamina.ingest_parquet(
    :'events_parquet',
    'sorted_events',
    ARRAY['counter_id', 'event_date', 'id'],
    'src_events'::regclass
);

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM sorted_events WHERE counter_id = 10') q) = '3',
        'sorted point lookup mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT counter_id, avg(length(url)) AS l, count(*) AS c FROM sorted_events WHERE url <> '''' GROUP BY counter_id HAVING count(*) > 2 ORDER BY l DESC LIMIT 5') q) = 1,
        'HAVING AVG(length) mismatch';
END $$;

-- ClickHouse SQL dialect compatibility (default lamina.sql_dialect = 'clickhouse')
DO $$ BEGIN
    ASSERT current_setting('lamina.sql_dialect') = 'clickhouse',
        'default sql_dialect should be clickhouse';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count() AS n FROM events PREWHERE notEmpty(url) SETTINGS max_threads = 2 FORMAT JSONEachRow') q) = '4',
        'ClickHouse count() / PREWHERE / SETTINGS / FORMAT mismatch';
    ASSERT (SELECT q->>'u' FROM lamina.query('SELECT uniq(region_id) AS u FROM events') q) = '2',
        'ClickHouse uniq() mismatch';
    ASSERT (SELECT q->>'c' FROM lamina.query('SELECT countIf(counter_id = 10) AS c FROM events') q) = '3',
        'ClickHouse countIf() mismatch';
    ASSERT (SELECT q->>'top_id' FROM lamina.query('SELECT argMax(id, amount) AS top_id FROM events') q) IS NOT NULL,
        'ClickHouse argMax() mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, id FROM events ORDER BY region_id ASC, id DESC LIMIT 1 BY region_id') q) = 2,
        'ClickHouse LIMIT BY mismatch';
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT 5 / 2 AS v') q) = '2.5',
        'ClickHouse float division mismatch';
END $$;

SET lamina.sql_dialect = 'postgres';
DO $$ BEGIN
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT 5 / 2 AS v') q) = '2',
        'Postgres integer division mismatch';
END $$;
RESET lamina.sql_dialect;

-- Multi-table Hash JOIN (INNER / LEFT / USING / empty table / ClickHouse normalization / bgworker)
CREATE TABLE src_join_orders (
    order_id integer,
    region_id integer,
    amount integer
);
INSERT INTO src_join_orders VALUES
    (1, 1, 100),
    (2, 1, 200),
    (3, 2, 300),
    (4, NULL, 400);
SELECT lamina.convert_table('src_join_orders', 'join_orders');

CREATE TABLE src_join_regions (
    region_id integer,
    region_name text,
    tier integer
);
INSERT INTO src_join_regions VALUES
    (1, 'us-east', 10),
    (1, 'us-east-dup', 20),
    (999, 'unused-region', 30);
SELECT lamina.convert_table_sorted('src_join_regions', 'join_regions', ARRAY['region_id']);

CREATE TABLE src_empty_dim (
    region_id integer,
    note text
);
SELECT lamina.convert_table('src_empty_dim', 'empty_dim');

DO $$ BEGIN
    -- 0-table query
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT 40 + 2 AS s') q) = '42',
        '0-table query mismatch';

    -- INNER JOIN with multi-match (2 orders with region_id=1 x 2 regions with region_id=1 = 4 rows)
    ASSERT (SELECT count(*) FROM lamina.query('SELECT o.order_id, r.region_name FROM join_orders o INNER JOIN join_regions r ON o.region_id = r.region_id') q) = 4,
        'INNER JOIN multi-match row count mismatch';

    -- LEFT JOIN preserves unmatched orders (region_id=2 and NULL) with NULL region_name
    ASSERT (SELECT count(*) FROM lamina.query('SELECT o.order_id, r.region_name FROM join_orders o LEFT JOIN join_regions r ON o.region_id = r.region_id') q) = 6,
        'LEFT JOIN row count mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT o.order_id FROM join_orders o LEFT JOIN join_regions r ON o.region_id = r.region_id WHERE r.region_name IS NULL') q) = 2,
        'LEFT JOIN anti-join IS NULL mismatch';

    -- LEFT JOIN against an empty v2 table (in-process fallback via source_schema)
    ASSERT (SELECT count(*) FROM lamina.query('SELECT e.id, d.note FROM events e LEFT JOIN empty_dim d ON e.region_id = d.region_id WHERE d.note IS NULL') q) = 4,
        'LEFT JOIN empty table mismatch';

    -- JOIN ... USING + GROUP BY + ORDER BY + ClickHouse derived subquery normalization
    ASSERT (SELECT q->>'cnt' FROM lamina.query('SELECT region_id, count(*) AS cnt FROM join_orders LEFT JOIN (SELECT region_id, tier FROM join_regions ORDER BY tier DESC LIMIT 1, 2) r USING (region_id) GROUP BY region_id ORDER BY region_id ASC LIMIT 1') q) = '4',
        'JOIN USING + ClickHouse derived subquery mismatch';

    -- Multi-table profile_query reports native_v2
    ASSERT (SELECT (lamina.profile_query('SELECT o.order_id, r.region_name FROM join_orders o JOIN join_regions r ON o.region_id = r.region_id')->>'engine')) = 'native_v2',
        'multi-table profile_query engine mismatch';
END $$;

-- Window Functions (OVER & WINDOW w AS (...), ranking, lag/lead, first_value/last_value, frames, JOIN, GROUP BY, PG vs CH)
DO $$ BEGIN
    -- Ranking + running sum + named WINDOW + ROWS frame
    ASSERT (SELECT q->>'rn' FROM lamina.query('SELECT order_id, row_number() OVER w AS rn FROM join_orders WINDOW w AS (PARTITION BY region_id ORDER BY order_id ASC) ORDER BY order_id ASC LIMIT 1') q) = '1',
        'window row_number() OVER w mismatch';
    ASSERT (SELECT q->>'rnk' FROM lamina.query('SELECT order_id, rank() OVER (ORDER BY region_id ASC) AS rnk FROM join_orders ORDER BY order_id ASC OFFSET 2 LIMIT 1') q) = '3',
        'window rank() tie mismatch';
    ASSERT (SELECT q->>'drnk' FROM lamina.query('SELECT order_id, dense_rank() OVER (ORDER BY region_id ASC) AS drnk FROM join_orders ORDER BY order_id ASC OFFSET 2 LIMIT 1') q) = '2',
        'window dense_rank() tie mismatch';
    ASSERT (SELECT q->>'run_s' FROM lamina.query('SELECT order_id, sum(amount) OVER (ORDER BY order_id ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS run_s FROM join_orders ORDER BY order_id DESC LIMIT 1') q) = '700',
        'window ROWS running sum mismatch';
    ASSERT (SELECT q->>'fv' FROM lamina.query('SELECT id, first_value(phrase) OVER (ORDER BY id ASC) AS fv, last_value(phrase) OVER (ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv FROM events ORDER BY id ASC LIMIT 1') q) IS NOT NULL,
        'window first_value/last_value mismatch';
    ASSERT (SELECT q->>'prv' FROM lamina.query('SELECT order_id, lag(amount, 1, -1) OVER (PARTITION BY region_id ORDER BY order_id) AS prv, lead(amount, 1, -2) OVER (PARTITION BY region_id ORDER BY order_id) AS nxt FROM join_orders WHERE region_id = 1 ORDER BY order_id DESC LIMIT 1') q) = '100',
        'window lag/lead mismatch';

    -- GROUP BY + HAVING + window over aggregate (region_id 1 and 2 both sum to 300 -> tied rank 1)
    ASSERT (SELECT q->>'rnk' FROM lamina.query('SELECT region_id, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS rnk FROM join_orders WHERE region_id IS NOT NULL GROUP BY region_id HAVING count(*) >= 1 ORDER BY region_id ASC LIMIT 1') q) = '1',
        'window over GROUP BY aggregate mismatch';

    -- JOIN + window referencing unprojected join column
    ASSERT (SELECT count(*) FROM lamina.query('SELECT o.order_id, sum(o.amount) OVER (PARTITION BY r.region_name) AS rs FROM join_orders o INNER JOIN join_regions r ON o.region_id = r.region_id') q) = 4,
        'JOIN + window mismatch';

    -- RANGE frame with INTERVAL on events.event_date
    ASSERT (SELECT count(*) FROM lamina.query('SELECT id, count(*) OVER (ORDER BY event_date ASC RANGE BETWEEN INTERVAL ''1 day'' PRECEDING AND INTERVAL ''1 day'' FOLLOWING) AS rc FROM events') q) = 4,
        'RANGE INTERVAL window mismatch';

    -- ClickHouse empty-frame sum() = 0 vs Postgres empty-frame sum() = NULL
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) OVER (ORDER BY order_id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s FROM join_orders ORDER BY order_id ASC LIMIT 1') q) = '0',
        'ClickHouse empty-frame sum mismatch';

    -- M2.2 r2 regressions: SELECT DISTINCT + ORDER BY window, ClickHouse shadowed alias in ORDER BY + JOIN
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT DISTINCT region_id, sum(amount) OVER (PARTITION BY region_id) AS s FROM join_orders WHERE region_id IS NOT NULL ORDER BY sum(amount) OVER (PARTITION BY region_id) + region_id ASC LIMIT 1') q) = '300',
        'DISTINCT ORDER BY window compound mismatch';
    ASSERT (SELECT (q->>'s')::bigint FROM lamina.query('SELECT DISTINCT o.region_id, sum(o.amount) OVER (PARTITION BY o.region_id) AS s FROM join_orders o JOIN join_regions r ON o.region_id = r.region_id ORDER BY sum(o.amount) OVER (PARTITION BY o.region_id)') q LIMIT 1) = 600,
        'JOIN DISTINCT ORDER BY window mismatch';
    ASSERT (SELECT (q->>'order_id')::int FROM lamina.query('SELECT o.order_id, sum(o.amount) OVER (PARTITION BY r.region_name) AS region_id FROM join_orders o JOIN join_regions r ON o.region_id = r.region_id ORDER BY region_id + row_number() OVER (ORDER BY o.order_id), o.order_id LIMIT 1') q) = 1,
        'ClickHouse JOIN shadowed alias + window in ORDER BY mismatch';
END $$;

CREATE TABLE src_win_r2 (
    id integer,
    ts timestamp,
    val double precision,
    ord integer
);
INSERT INTO src_win_r2 VALUES
    (1, '2024-01-01 00:00:00', 10.0, 100),
    (2, '2024-01-02 01:00:00', 20.0, 50),
    (3, '2024-01-05 00:00:00', 'Infinity'::float8, 10);
SELECT lamina.convert_table('src_win_r2', 'win_r2');

DO $$ BEGIN
    -- Multi-component INTERVAL in RANGE
    ASSERT (SELECT (q->>'c')::int FROM lamina.query('SELECT id, count(*) OVER (ORDER BY ts ASC RANGE BETWEEN INTERVAL ''1 day 2 hours'' PRECEDING AND INTERVAL ''1 day 2 hours'' FOLLOWING) AS c FROM win_r2 ORDER BY id ASC LIMIT 1') q) = 2,
        'multi-component INTERVAL RANGE mismatch';

    -- ClickHouse single-table shadowed alias `ord` in ORDER BY with window
    ASSERT (SELECT (q->>'id')::int FROM lamina.query('SELECT id, (1000 - ord) AS ord FROM win_r2 ORDER BY ord + row_number() OVER (ORDER BY id) ASC LIMIT 1') q) = 1,
        'ClickHouse single-table shadowed alias + window ORDER BY mismatch';

    -- Infinite f64 offset in RANGE FOLLOWING .. UNBOUNDED FOLLOWING
    ASSERT (SELECT (q->>'c')::int FROM lamina.query('SELECT id, count(*) OVER (ORDER BY val ASC RANGE BETWEEN CAST(''Infinity'' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c FROM win_r2 ORDER BY id ASC LIMIT 1') q) = 1,
        'Infinity FOLLOWING RANGE mismatch';
    ASSERT (SELECT (q->>'c')::int FROM lamina.query('SELECT id, count(*) OVER (ORDER BY val ASC RANGE BETWEEN CAST(''Infinity'' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c FROM win_r2 WHERE id <= 2 ORDER BY id ASC LIMIT 1') q) = 0,
        'Infinity FOLLOWING RANGE (no +Inf) mismatch';

    -- Unused WINDOW with invalid column fails cleanly
    BEGIN
        PERFORM lamina.query('SELECT id FROM win_r2 WINDOW w1 AS (ORDER BY bogus_col)');
        RAISE EXCEPTION 'expected invalid unused WINDOW column to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;

    -- SELECT DISTINCT + ORDER BY unprojected window fails cleanly
    BEGIN
        PERFORM lamina.query('SELECT DISTINCT ord FROM win_r2 ORDER BY row_number() OVER ()');
        RAISE EXCEPTION 'expected unprojected DISTINCT ORDER BY window to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

SET lamina.sql_dialect = 'postgres';
DO $$ BEGIN
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) OVER (ORDER BY order_id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s FROM join_orders ORDER BY order_id ASC LIMIT 1') q) IS NULL,
        'Postgres empty-frame sum should be NULL';
    ASSERT (SELECT q->>'order_id' FROM lamina.query('SELECT order_id FROM join_orders ORDER BY row_number() OVER (ORDER BY region_id DESC, order_id ASC) ASC LIMIT 1') q) = '4',
        'Postgres ORDER BY window DESC NULLS FIRST mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT DISTINCT region_id, sum(amount) OVER (PARTITION BY region_id) AS s FROM join_orders WHERE region_id IS NOT NULL ORDER BY sum(amount) OVER (PARTITION BY region_id) + region_id ASC LIMIT 1') q) = '300',
        'Postgres DISTINCT ORDER BY window mismatch';

    -- M2.2 r3 regressions in Postgres dialect:
    -- Bug 1: Compound ORDER BY `ord + 1` resolves to table column `win_r2.ord` (not SELECT alias `ord`)
    ASSERT (SELECT (q->>'id')::int FROM lamina.query('SELECT id, (1000 - ord) AS ord FROM win_r2 ORDER BY ord + 1 ASC LIMIT 1') q) = 3,
        'Postgres compound ORDER BY must resolve table column ord';
    ASSERT (SELECT (q->>'id')::int FROM lamina.query('SELECT id, sum(ord) OVER (PARTITION BY id) AS ord FROM win_r2 ORDER BY ord + 1 ASC LIMIT 1') q) = 3,
        'Postgres windowed compound ORDER BY must resolve table column ord';

    -- Bug 3: RANGE FOLLOWING .. UNBOUNDED FOLLOWING with trailing NULL/NaN & -Inf/+Inf
    ASSERT (SELECT (q->>'c')::int FROM lamina.query('SELECT id, count(*) OVER (ORDER BY ord ASC NULLS LAST RANGE BETWEEN 50 FOLLOWING AND UNBOUNDED FOLLOWING) AS c FROM (SELECT id, NULLIF(ord, 100) AS ord FROM win_r2) t ORDER BY id ASC LIMIT 1') q) = 1,
        'Postgres Int RANGE trailing NULL mismatch';
    ASSERT (SELECT (q->>'c')::int FROM lamina.query('SELECT id, count(*) OVER (ORDER BY val ASC NULLS LAST RANGE BETWEEN CAST(''Infinity'' AS float8) FOLLOWING AND UNBOUNDED FOLLOWING) AS c FROM (SELECT id, CASE WHEN id = 1 THEN ''-Infinity''::float8 ELSE val END AS val FROM win_r2) t ORDER BY id ASC LIMIT 1') q) = 3,
        'Postgres -Inf + +Inf RANGE mismatch';

    -- Minor 4: SELECT DISTINCT id ORDER BY win_r2.id succeeds; ORDER BY 99 / 0 / -1 and duplicate aliases error
    ASSERT (SELECT (q->>'id')::int FROM lamina.query('SELECT DISTINCT id FROM win_r2 ORDER BY win_r2.id DESC LIMIT 1') q) = 3,
        'Postgres DISTINCT ORDER BY qualified col mismatch';
    BEGIN
        PERFORM lamina.query('SELECT DISTINCT id AS ord, val AS ord FROM win_r2 ORDER BY ord');
        RAISE EXCEPTION 'expected duplicate alias in DISTINCT ORDER BY to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT id AS ord, val AS ord FROM win_r2 ORDER BY ord');
        RAISE EXCEPTION 'expected duplicate alias in ORDER BY to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT id FROM win_r2 ORDER BY 99');
        RAISE EXCEPTION 'expected out-of-range ORDER BY ordinal to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT id, sum(ord) FROM win_r2 GROUP BY id WINDOW w1 AS (ORDER BY percentile_cont(0.5) WITHIN GROUP (ORDER BY bogus_col))');
        RAISE EXCEPTION 'expected invalid WITHIN GROUP column in unused WINDOW to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

-- M2.3: WITH TOTALS, ROLLUP, WITH ROLLUP, GROUPING(...), GROUP BY () (Postgres & ClickHouse)
SET lamina.sql_dialect = 'clickhouse';
DO $$ BEGIN
    -- ROLLUP(region_id) with real NULL group vs rolled-up NULL row via GROUPING(region_id)
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, GROUPING(region_id) AS g, count() AS cnt, sum(amount) AS s FROM join_orders GROUP BY ROLLUP(region_id)') q) = 4,
        'ClickHouse ROLLUP(region_id) row count mismatch';
    ASSERT (SELECT (q->>'s')::bigint FROM lamina.query('SELECT region_id, GROUPING(region_id) AS g, sum(amount) AS s FROM join_orders GROUP BY ROLLUP(region_id) ORDER BY g DESC LIMIT 1') q) = 1000,
        'ClickHouse ROLLUP grand total mismatch';

    -- WITH ROLLUP + WITH TOTALS + ORDER BY / LIMIT / HAVING / OVER / JOIN
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, count() AS cnt, sum(amount) AS s FROM join_orders GROUP BY region_id WITH TOTALS HAVING count() > 10') q) = 1,
        'ClickHouse WITH TOTALS pre-HAVING mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, count() AS cnt, sum(amount) AS s FROM join_orders GROUP BY region_id WITH TOTALS ORDER BY s DESC LIMIT 1 OFFSET 1') q) = 2,
        'ClickHouse WITH TOTALS post-LIMIT row count mismatch';
    ASSERT (SELECT (q->>'s')::bigint FROM lamina.query('SELECT region_id, count() AS cnt, sum(amount) AS s FROM join_orders GROUP BY region_id WITH TOTALS ORDER BY s DESC LIMIT 1 OFFSET 1') q OFFSET 1 LIMIT 1) = 1000,
        'ClickHouse WITH TOTALS post-LIMIT row mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, order_id, count() AS cnt FROM join_orders GROUP BY region_id, order_id WITH ROLLUP WITH TOTALS') q) = 9,
        'ClickHouse WITH ROLLUP WITH TOTALS row count mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, count() AS cnt FROM empty_dim GROUP BY region_id WITH TOTALS') q) = 0,
        'ClickHouse empty WITH TOTALS should emit 0 rows';
    ASSERT (SELECT (q->>'cnt')::bigint FROM lamina.query('SELECT count() AS cnt FROM empty_dim GROUP BY ()') q) = 0,
        'ClickHouse empty GROUP BY () mismatch';

    -- JOIN + ROLLUP + GROUPING + OVER (...)
    ASSERT (SELECT count(*) FROM lamina.query('SELECT r.region_name, o.region_id, GROUPING(r.region_name, o.region_id) AS m, count() AS cnt, sum(count()) OVER (PARTITION BY GROUPING(r.region_name, o.region_id)) AS lvl_tot FROM join_orders o LEFT JOIN join_regions r ON o.region_id = r.region_id GROUP BY ROLLUP(r.region_name, o.region_id)') q) = 8,
        'ClickHouse JOIN + ROLLUP + GROUPING + WINDOW row count mismatch';

    -- ClickHouse SELECT alias of GROUPING(select_alias) in HAVING & ORDER BY expr (single-table + joined)
    ASSERT (SELECT (q->>'cnt')::bigint FROM lamina.query('SELECT region_id AS rid, GROUPING(rid) AS gm, count() AS cnt FROM join_orders GROUP BY rid WITH ROLLUP HAVING gm = 1') q) = 4,
        'ClickHouse HAVING gm = 1 mismatch';
    ASSERT (SELECT (q->>'cnt')::bigint FROM lamina.query('SELECT r.region_name AS reg, GROUPING(reg) AS gm, count() AS cnt FROM join_orders o LEFT JOIN join_regions r ON o.region_id = r.region_id GROUP BY reg WITH ROLLUP HAVING gm = 1') q) = 6,
        'ClickHouse joined HAVING gm = 1 mismatch';

    -- Error: GROUP BY () WITH TOTALS must fail cleanly
    BEGIN
        PERFORM lamina.query('SELECT count() FROM join_orders GROUP BY () WITH TOTALS');
        RAISE EXCEPTION 'expected GROUP BY () WITH TOTALS to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

SET lamina.sql_dialect = 'postgres';
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, GROUPING(region_id) AS g, count(*) AS cnt, sum(amount) AS s FROM join_orders GROUP BY ROLLUP(region_id)') q) = 4,
        'Postgres ROLLUP(region_id) row count mismatch';
    ASSERT (SELECT (q->>'g')::int FROM lamina.query('SELECT region_id, GROUPING(region_id) AS g, count(*) AS cnt FROM empty_dim GROUP BY ROLLUP(region_id)') q) = 1,
        'Postgres empty ROLLUP grand total mismatch';
    ASSERT (SELECT (q->>'lvl')::bigint FROM lamina.query('SELECT o.region_id, r.region_name, GROUPING(o.region_id, r.region_name) AS m, sum(count(*)) OVER (PARTITION BY GROUPING(o.region_id, r.region_name)) AS lvl FROM join_orders o LEFT JOIN join_regions r ON o.region_id = r.region_id GROUP BY ROLLUP(o.region_id, r.region_name) ORDER BY m DESC LIMIT 1') q) = 6,
        'Postgres JOIN + ROLLUP + GROUPING + WINDOW mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, GROUPING(region_id) AS g, count(*) AS cnt FROM join_orders GROUP BY (region_id)') q) = 3,
        'Postgres parenthesized GROUP BY (region_id) mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, GROUPING((region_id)) AS g, count(*) AS cnt FROM join_orders GROUP BY ROLLUP(region_id)') q) = 4,
        'Postgres parenthesized GROUPING((region_id)) mismatch';
    BEGIN
        PERFORM lamina.query('SELECT order_id FROM join_orders HAVING GROUPING(region_id) = 0');
        RAISE EXCEPTION 'expected ungrouped HAVING GROUPING to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;

    -- WITH TOTALS / WITH ROLLUP rejected in Postgres dialect; GROUPING in WHERE / ungrouped rejected
    BEGIN
        PERFORM lamina.query('SELECT region_id, count(*) FROM join_orders GROUP BY region_id WITH TOTALS');
        RAISE EXCEPTION 'expected WITH TOTALS in postgres dialect to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT region_id, count(*) FROM join_orders GROUP BY region_id WITH ROLLUP');
        RAISE EXCEPTION 'expected WITH ROLLUP in postgres dialect to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT GROUPING(region_id) FROM join_orders');
        RAISE EXCEPTION 'expected ungrouped GROUPING to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT region_id, count(*) FROM join_orders WHERE GROUPING(region_id) = 0 GROUP BY region_id');
        RAISE EXCEPTION 'expected GROUPING in WHERE to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

-- M2.3 Iteration 3: Structural AST key prevents Display collisions like (flag = true) IS NULL vs flag = (true IS NULL)
CREATE TABLE src_flag_test (id integer, flag boolean);
INSERT INTO src_flag_test VALUES (1, true), (2, false), (3, NULL);
SELECT lamina.convert_table('src_flag_test', 'flag_test');

SET lamina.sql_dialect = 'postgres';
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.query('SELECT (flag = true) IS NULL AS grp_key, ((flag = true) IS NULL) AS same_key, GROUPING(((flag = true) IS NULL)) AS g, count(*) AS cnt FROM flag_test GROUP BY (flag = true) IS NULL') q) = 2,
        'matching parenthesized (flag = true) IS NULL grouping mismatch';
    BEGIN
        PERFORM lamina.query('SELECT (flag = true) IS NULL AS grp_key, flag = (true IS NULL) AS wrong, GROUPING(flag = (true IS NULL)) AS g, count(*) AS cnt FROM flag_test GROUP BY (flag = true) IS NULL');
        RAISE EXCEPTION 'expected GROUPING(flag = (true IS NULL)) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT (flag = true) IS NULL AS grp_key, count(*) AS cnt FROM flag_test GROUP BY (flag = true) IS NULL HAVING flag = (true IS NULL)');
        RAISE EXCEPTION 'expected HAVING flag = (true IS NULL) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT DISTINCT (flag = true) IS NULL AS v FROM flag_test ORDER BY flag = (true IS NULL)');
        RAISE EXCEPTION 'expected DISTINCT ORDER BY flag = (true IS NULL) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

-- M2.3 Iteration 4: GROUP BY ALL integer constants & CastKind/DataType alias canonicalization
SET lamina.sql_dialect = 'clickhouse';
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, 1 AS c, GROUPING(region_id) AS g, count() AS cnt FROM join_orders GROUP BY ALL WITH ROLLUP') q) = 7,
        'ClickHouse GROUP BY ALL WITH ROLLUP constant row count mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, 1 AS c, GROUPING(region_id) AS g, count() AS cnt FROM join_orders GROUP BY ALL WITH ROLLUP') q WHERE (q->>'c')::int = 1 AND (q->>'g')::int = 0) = 3,
        'ClickHouse GROUP BY ALL WITH ROLLUP detail c=1 row count mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT region_id, 1 AS c, GROUPING(region_id) AS g, count() AS cnt FROM join_orders GROUP BY ALL WITH ROLLUP') q WHERE q->>'c' IS NULL AND (q->>'g')::int = 0) = 3,
        'ClickHouse GROUP BY ALL WITH ROLLUP (region_id, NULL) rollup level mismatch';
    ASSERT (SELECT (q->>'cnt')::bigint FROM lamina.query('SELECT 2 AS c, count() AS cnt FROM join_orders GROUP BY ALL') q) = 4,
        'ClickHouse GROUP BY ALL constant-only mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT 99 AS c, region_id, count() AS cnt FROM join_orders GROUP BY ALL') q) = 3,
        'ClickHouse GROUP BY ALL out-of-range constant mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT -1 AS c, region_id, count() AS cnt FROM join_orders GROUP BY ALL') q) = 3,
        'ClickHouse GROUP BY ALL negative constant mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count() AS cnt FROM join_orders GROUP BY amount::int') q) = 4,
        'ClickHouse CAST vs :: canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count() AS cnt FROM join_orders GROUP BY CAST(amount AS integer)') q) = 4,
        'ClickHouse int vs integer canonicalization mismatch';
    -- M2.3 Iteration 5: dec, char/char(1), timestamptz[(p)], float(24)/float(53), numeric(p)/numeric(p,0)
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS dec) AS v, count() AS cnt FROM join_orders GROUP BY amount::numeric') q) = 4,
        'ClickHouse dec vs numeric canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS char) AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS char(1))') q) = 3,
        'ClickHouse char vs char(1) canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(event_time AS timestamptz(6)) AS v, count() AS cnt FROM events GROUP BY CAST(event_time AS timestamp(6) with time zone)') q) = 4,
        'ClickHouse timestamptz(6) vs timestamp(6) with time zone canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS float(24)) AS v, count() AS cnt FROM join_orders GROUP BY amount::real') q) = 4,
        'ClickHouse float(24) vs real canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS float(53)) AS v, count() AS cnt FROM join_orders GROUP BY CAST(amount AS double precision)') q) = 4,
        'ClickHouse float(53) vs double precision canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS numeric(10)) AS v, count() AS cnt FROM join_orders GROUP BY amount::numeric(10, 0)') q) = 4,
        'ClickHouse numeric(10) vs numeric(10, 0) canonicalization mismatch';
    -- M2.3 Iteration 6: Nullable/LowCardinality string width casts + bpchar(1) + quoted "char"
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT CAST(''alpha'' AS Nullable(char)) AS v FROM events LIMIT 1') q) = 'a',
        'ClickHouse Nullable(char) truncation mismatch';
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT CAST('''' AS LowCardinality(char(1))) AS v FROM events LIMIT 1') q) = ' ',
        'ClickHouse LowCardinality(char(1)) padding mismatch';
    ASSERT (SELECT q->>'v' FROM lamina.query('SELECT CAST(''alpha'' AS Nullable(varchar(2))) AS v FROM events LIMIT 1') q) = 'al',
        'ClickHouse Nullable(varchar(2)) truncation mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS LowCardinality(char)) AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS LowCardinality(char(1)))') q) = 3,
        'ClickHouse LowCardinality(char) vs LowCardinality(char(1)) grouping mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS char(1)) AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS bpchar(1))') q) = 3,
        'ClickHouse char(1) vs bpchar(1) canonicalization mismatch';
    -- M2.3 Iteration 7: symmetric quoted lowercase PG catalog types (direct + GROUP BY + truncation)
    ASSERT (SELECT q->>'vc2' = 'al' AND q->>'nvc2' = 'al' AND (q->>'i4')::int = 1 FROM lamina.query('SELECT CAST(''alpha'' AS "varchar"(2)) AS vc2, CAST(''alpha'' AS Nullable("varchar"(2))) AS nvc2, CAST(1.6 AS "int4") AS i4 FROM events LIMIT 1') q),
        'ClickHouse quoted "varchar"(2) / Nullable("varchar"(2)) / "int4" eval mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count() AS cnt FROM join_orders GROUP BY CAST(amount AS "int4")') q) = 4,
        'ClickHouse int vs quoted "int4" GROUP BY symmetry mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS "bpchar") AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS bpchar)') q) = 3,
        'ClickHouse quoted "bpchar" vs bpchar canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS "varchar"(2)) AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS varchar(2))') q) = 3,
        'ClickHouse quoted "varchar"(2) vs varchar(2) canonicalization mismatch';
    -- M2.3 Iteration 8: 2-arg ClickHouse CAST parity for parameterized non-string types & wrapper rejection
    ASSERT (SELECT q->>'a_qn' = q->>'b_qn' AND q->>'a_nqn' = q->>'b_nqn' AND q->>'a_lcqn' = q->>'b_lcqn' AND q->>'a_n' = q->>'b_n' AND q->>'a_dec' = q->>'b_dec' AND q->>'a_dt' = q->>'b_dt' AND q->>'a_qn0' = q->>'b_qn0' FROM lamina.query('SELECT CAST(amount AS "numeric"(10, 2)) AS a_qn, CAST(amount, ''"numeric"(10, 2)'') AS b_qn, CAST(amount AS Nullable("numeric"(10, 2))) AS a_nqn, CAST(amount, ''Nullable("numeric"(10, 2))'') AS b_nqn, CAST(amount AS LowCardinality("numeric"(10, 2))) AS a_lcqn, CAST(amount, ''LowCardinality("numeric"(10, 2))'') AS b_lcqn, CAST(amount AS numeric(10, 2)) AS a_n, CAST(amount, ''numeric(10, 2)'') AS b_n, CAST(amount AS Decimal(10, 2)) AS a_dec, CAST(amount, ''Decimal(10, 2)'') AS b_dec, CAST(event_time AS DateTime64(3, ''UTC'')) AS a_dt, CAST(event_time, ''DateTime64(3, ''''UTC'''')'') AS b_dt, CAST(amount AS "numeric"(0)) AS a_qn0, CAST(amount, ''"numeric"(0)'') AS b_qn0 FROM events ORDER BY id LIMIT 1') q),
        'ClickHouse 2-arg CAST parameterized non-string parity mismatch';
    BEGIN
        PERFORM lamina.query('SELECT CAST(phrase, ''"varchar"(0)'') AS v FROM events LIMIT 1');
        RAISE EXCEPTION 'expected 2-arg "varchar"(0) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(phrase, ''"bpchar"(0)'') AS v FROM events LIMIT 1');
        RAISE EXCEPTION 'expected 2-arg "bpchar"(0) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(phrase, ''Nullable("varchar"(0))'') AS v FROM events LIMIT 1');
        RAISE EXCEPTION 'expected 2-arg Nullable("varchar"(0)) to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(id, ''Nullable("int4"'') AS v FROM events LIMIT 1');
        RAISE EXCEPTION 'expected unclosed Nullable("int4" to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;

SET lamina.sql_dialect = 'postgres';
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count(*) AS cnt FROM join_orders GROUP BY amount::int') q) = 4,
        'Postgres CAST vs :: canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS integer)') q) = 4,
        'Postgres int vs integer canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS dec) AS v, count(*) AS cnt FROM join_orders GROUP BY amount::numeric') q) = 4,
        'Postgres dec vs numeric canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS char) AS v, count(*) AS cnt FROM events GROUP BY CAST(phrase AS char(1))') q) = 3,
        'Postgres char vs char(1) canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS char(1)) AS v, count() AS cnt FROM events GROUP BY CAST(phrase AS bpchar(1))') q) = 3,
        'Postgres char(1) vs bpchar(1) canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(event_time AS timestamptz) AS v, count(*) AS cnt FROM events GROUP BY CAST(event_time AS timestamp with time zone)') q) = 4,
        'Postgres timestamptz vs timestamp with time zone canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(event_time AS timestamptz(6)) AS v, count(*) AS cnt FROM events GROUP BY CAST(event_time AS timestamp(6) with time zone)') q) = 4,
        'Postgres timestamptz(6) vs timestamp(6) with time zone canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS float(24)) AS v, count(*) AS cnt FROM join_orders GROUP BY amount::real') q) = 4,
        'Postgres float(24) vs real canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS float(53)) AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS double precision)') q) = 4,
        'Postgres float(53) vs double precision canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS numeric(10)) AS v, count(*) AS cnt FROM join_orders GROUP BY amount::numeric(10, 0)') q) = 4,
        'Postgres numeric(10) vs numeric(10, 0) canonicalization mismatch';
    -- M2.3 Iteration 7: all 13 is_pg_quoted_typname entries in SELECT & GROUP BY + symmetry + truncation
    ASSERT (SELECT (q->>'i4')::int = 1 AND q->>'vc2' = 'al' FROM lamina.query('SELECT CAST(id > 2 AS "bool") AS b, CAST(id AS "int2") AS i2, CAST(id AS "int4") AS i4, CAST(id AS "int8") AS i8, CAST(amount AS "float4") AS f4, CAST(amount AS "float8") AS f8, CAST(amount AS "numeric") AS n1, CAST(amount AS "numeric"(10, 2)) AS n2, CAST(event_date AS "date") AS dt, CAST(phrase AS "text") AS txt, CAST(phrase AS "varchar") AS vc, CAST(''alpha'' AS "varchar"(2)) AS vc2, CAST(phrase AS "bpchar") AS bp, CAST(event_time AS "timestamp") AS ts, CAST(event_time AS "timestamptz") AS tstz FROM events ORDER BY id LIMIT 1') q),
        'Postgres direct quoted PG catalog types mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS int) AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS "int4")') q) = 4,
        'Postgres int vs quoted "int4" GROUP BY symmetry mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS "int4") AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS "int4")') q) = 4,
        'Postgres direct GROUP BY quoted "int4" mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS "bpchar") AS v, count(*) AS cnt FROM events GROUP BY CAST(phrase AS bpchar)') q) = 3,
        'Postgres quoted "bpchar" vs bpchar canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS "varchar"(2)) AS v, count(*) AS cnt FROM events GROUP BY CAST(phrase AS varchar(2))') q) = 3,
        'Postgres quoted "varchar"(2) vs varchar(2) canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(phrase AS varchar(2)) AS v, count(*) AS cnt FROM events GROUP BY CAST(phrase AS "varchar"(2))') q) = 3,
        'Postgres varchar(2) vs quoted "varchar"(2) canonicalization mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT CAST(amount AS "numeric"(10, 2)) AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS numeric(10, 2))') q) = 4,
        'Postgres quoted "numeric"(10, 2) vs numeric(10, 2) mismatch';
    BEGIN
        PERFORM lamina.query('SELECT CAST(amount AS int) AS v, count(*) AS cnt FROM join_orders GROUP BY CAST(amount AS bigint)');
        RAISE EXCEPTION 'expected int vs bigint GROUP BY mismatch to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(event_time AS timestamp) AS v, count(*) AS cnt FROM events GROUP BY CAST(event_time AS timestamptz)');
        RAISE EXCEPTION 'expected timestamp vs timestamptz GROUP BY mismatch to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(phrase AS "char") AS v, count(*) AS cnt FROM events GROUP BY CAST(phrase AS char)');
        RAISE EXCEPTION 'expected quoted "char" vs char GROUP BY mismatch to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(phrase AS "char") AS v FROM events LIMIT 1');
        RAISE EXCEPTION 'expected direct quoted "char" to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
    BEGIN
        PERFORM lamina.query('SELECT CAST(amount AS "INT4") AS v FROM join_orders LIMIT 1');
        RAISE EXCEPTION 'expected direct quoted "INT4" to error';
    EXCEPTION WHEN others THEN
        NULL;
    END;
END $$;
RESET lamina.sql_dialect;

-- =============================================================================
-- M3 (R4): Observability (lamina.explain, profile_query ExecStats) & Memory Safety
-- =============================================================================
CREATE TABLE src_m3_big AS
SELECT
    i AS id,
    (i % 7)::integer AS grp,
    repeat('m3_payload_' || i::text || '_', 8) AS payload
FROM generate_series(1, 20000) AS i;
SELECT lamina.convert_table_sorted('src_m3_big', 'm3_big', ARRAY['id']);

DO $$
DECLARE
    exp_lines text[];
    prof jsonb;
    guc_val text;
    mem_err text;
BEGIN
    SELECT array_agg(line) INTO exp_lines FROM lamina.explain('SELECT count(*) FROM m3_big') AS line;
    ASSERT exp_lines[1] = 'Execution Path: metadata_only', format('unexpected explain path: %s', exp_lines[1]);
    ASSERT 'Granules Scanned: 0' = ANY(exp_lines), format('expected Granules Scanned: 0 in %s', exp_lines::text);
    ASSERT 'Rows Scanned: 0' = ANY(exp_lines), format('expected Rows Scanned: 0 in %s', exp_lines::text);

    SELECT array_agg(line) INTO exp_lines FROM lamina.explain('SELECT id, row_number() OVER (ORDER BY id) AS rn FROM m3_big WHERE id > 17000 LIMIT 5') AS line;
    ASSERT exp_lines[1] = 'Execution Path: generic', format('unexpected generic explain path: %s', exp_lines[1]);

    prof := lamina.profile_query('SELECT id, payload || '''' AS p FROM m3_big ORDER BY id DESC LIMIT 5');
    ASSERT prof ? 'execution_path'
       AND prof ? 'exec_mode'
       AND prof ? 'parts_total'
       AND prof ? 'parts_pruned'
       AND prof ? 'parts_scanned'
       AND prof ? 'granules_total'
       AND prof ? 'granules_scanned'
       AND prof ? 'granules_pruned'
       AND prof ? 'rows_scanned'
       AND prof ? 'peak_memory_bytes',
        format('profile_query missing M3 telemetry keys: %s', prof::text);
    ASSERT (prof->>'granules_scanned')::int + (prof->>'granules_pruned')::int = (prof->>'granules_total')::int,
        format('granule invariant failed: %s', prof::text);
    ASSERT (prof->>'parts_scanned')::int + (prof->>'parts_pruned')::int = (prof->>'parts_total')::int,
        format('part invariant failed: %s', prof::text);
    ASSERT (prof->>'peak_memory_bytes')::bigint > 0,
        format('expected peak_memory_bytes > 0: %s', prof::text);

    -- EXPLAIN / EXPLAIN ANALYZE via lamina.query
    ASSERT (SELECT count(*) FROM lamina.query('EXPLAIN SELECT count(*) FROM m3_big')) >= 8,
        'lamina.query EXPLAIN returned too few lines';
    ASSERT (SELECT count(*) FROM lamina.query('EXPLAIN ANALYZE SELECT count(*) FROM m3_big')) >= 8,
        'lamina.query EXPLAIN ANALYZE returned too few lines';
    ASSERT (SELECT (q->>'c')::bigint = 20000 FROM lamina.query('SELECT count(*) AS c FROM m3_big') q),
        'unexpected m3_big count';

    -- Streaming Top-K & early LIMIT on >10k table
    ASSERT (SELECT count(*) FROM lamina.query('SELECT id, payload || '''' AS p FROM m3_big ORDER BY id DESC LIMIT 10 OFFSET 5') q) = 10,
        'streaming Top-K mismatch';
    ASSERT (SELECT count(*) FROM lamina.query('SELECT id, payload || '''' AS p FROM m3_big LIMIT 5') q) = 5,
        'early-stop LIMIT mismatch';

    -- GUC default & budget enforcement + clean recovery
    guc_val := current_setting('lamina.generic_max_memory_mb');
    ASSERT guc_val = '256', format('expected default 256, got %s', guc_val);

    EXECUTE 'SET lamina.generic_max_memory_mb = 1';
    BEGIN
        PERFORM lamina.query('SELECT id, payload || ''_x'' AS p FROM m3_big GROUP BY id, payload');
        RAISE EXCEPTION 'expected memory budget error under 1 MB limit';
    EXCEPTION WHEN others THEN
        mem_err := SQLERRM;
        ASSERT position('lamina.generic_max_memory_mb' in mem_err) > 0,
            format('unexpected memory budget error: %s', mem_err);
    END;
    EXECUTE 'RESET lamina.generic_max_memory_mb';
    ASSERT current_setting('lamina.generic_max_memory_mb') = '256', 'RESET generic_max_memory_mb failed';
    ASSERT (SELECT (q->>'c')::bigint = 20000 FROM lamina.query('SELECT count(*) AS c FROM m3_big') q),
        'post-budget-error recovery query failed';
END $$;

-- Non-superuser must be denied lamina.explain
CREATE ROLE lamina_m3_nonsuper;
DO $$
BEGIN
    SET LOCAL ROLE lamina_m3_nonsuper;
    BEGIN
        PERFORM * FROM lamina.explain('SELECT count(*) FROM m3_big');
        RAISE EXCEPTION 'expected non-superuser lamina.explain to fail';
    EXCEPTION WHEN insufficient_privilege THEN
        NULL;
    END;
    RESET ROLE;
END $$;
DROP ROLE lamina_m3_nonsuper;

DELETE FROM lamina.tables WHERE name = 'm3_big';
DROP FOREIGN TABLE IF EXISTS public.m3_big;
DROP TABLE src_m3_big;

-- =============================================================================
-- M4 (R3 + R4 FDW EXPLAIN): Typed SQL via lamina_fdw & Non-Superuser ACLs
-- =============================================================================
-- 1. Verify auto-created foreign tables exist in public and non-colliding
DO $$
BEGIN
    ASSERT EXISTS (
        SELECT 1 FROM pg_catalog.pg_foreign_table ft
        JOIN pg_catalog.pg_class c ON c.oid = ft.ftrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relname = 'events'
    ), 'expected public.events foreign table to be auto-created';
    ASSERT (SELECT count(*) FROM public.events) = (SELECT row_count FROM lamina.tables WHERE name = 'events'),
        'public.events FDW count mismatch';
END $$;

-- Collision test: existing heap table in public must NOT be overwritten
CREATE TABLE public.m4_collide (id bigint, tag text);
INSERT INTO public.m4_collide VALUES (1, 'heap_only');
SELECT lamina.convert_table('public.m4_collide', 'm4_collide');
DO $$
DECLARE
    rk char;
BEGIN
    SELECT c.relkind INTO rk
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relname = 'm4_collide';
    ASSERT rk = 'r', format('expected public.m4_collide to remain heap table (r), got %s', rk);
END $$;

-- 2. All 10 supported PostgreSQL types + special values + NULLs + char(4) + UTF-8
CREATE SCHEMA m4_schema;
CREATE TABLE public.m4_types_src (
    b boolean,
    i2 smallint,
    i4 integer,
    i8 bigint,
    f8 double precision,
    d date,
    ts timestamp without time zone,
    t text,
    vc character varying(16),
    ch character(4)
);
INSERT INTO public.m4_types_src VALUES
    (true,  -32768, -2147483648, -9223372036854775808, 'NaN'::float8,      '2026-01-01', '2026-01-01 10:20:30.123456', '東京', 'v1', 'AB'),
    (false,  32767,  2147483647,  9223372036854775807, 'Infinity'::float8, '1969-12-31', '1999-12-31 23:59:59.999999', '',     'varchar_ok', 'WXYZ'),
    (true,   0,      0,           0,                  '-Infinity'::float8, '2000-02-29', '2000-02-29 00:00:00',        'zero', 'neg_zero', 'Z'),
    (NULL,   NULL,   NULL,        NULL,               '-0.0'::float8,      NULL,         NULL,                         NULL,   NULL, NULL);

SELECT lamina.convert_table_sorted('public.m4_types_src', 'm4_types', ARRAY['i8']);
SELECT lamina.create_foreign_table('m4_types', 'm4_types_custom', 'm4_schema');

DO $$
DECLARE
    mismatch_cnt int;
    row_cnt int;
    nan_cnt int;
    inf_cnt int;
    ninf_cnt int;
    negzero_sign text;
    ch_len int;
    ch_val text;
    utf8_val text;
BEGIN
    -- Exact PostgreSQL type & typmod parity against source heap table
    SELECT count(*) INTO mismatch_cnt
    FROM (
        (SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS typ
         FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'public.m4_types_src'::regclass AND a.attnum > 0 AND NOT a.attisdropped)
        EXCEPT
        (SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS typ
         FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = 'm4_schema.m4_types_custom'::regclass AND a.attnum > 0 AND NOT a.attisdropped)
    ) diff;
    ASSERT mismatch_cnt = 0, format('FDW column type/typmod mismatch count: %s', mismatch_cnt);

    SELECT count(*) INTO row_cnt FROM m4_schema.m4_types_custom;
    ASSERT row_cnt = 4, format('expected 4 rows, got %s', row_cnt);

    SELECT count(*) INTO nan_cnt FROM m4_schema.m4_types_custom WHERE f8 = 'NaN'::float8;
    SELECT count(*) INTO inf_cnt FROM m4_schema.m4_types_custom WHERE f8 = 'Infinity'::float8;
    SELECT count(*) INTO ninf_cnt FROM m4_schema.m4_types_custom WHERE f8 = '-Infinity'::float8;
    SELECT f8::text INTO negzero_sign FROM m4_schema.m4_types_custom WHERE b IS NULL;
    SELECT pg_column_size(ch), ch::text, t INTO ch_len, ch_val, utf8_val FROM m4_schema.m4_types_custom WHERE i2 = -32768;

    ASSERT nan_cnt = 1, format('expected 1 NaN row, got %s', nan_cnt);
    ASSERT inf_cnt = 1, format('expected 1 Infinity row, got %s', inf_cnt);
    ASSERT ninf_cnt = 1, format('expected 1 -Infinity row, got %s', ninf_cnt);
    ASSERT negzero_sign = '-0', format('expected -0.0 preserved, got %s', negzero_sign);
    ASSERT ch_len = 8 AND ch_val = 'AB', format('expected bpchar(4) padded (size 8, text AB), got len=%s val=%L', ch_len, ch_val);
    ASSERT utf8_val = '東京', format('expected UTF-8 東京, got %s', utf8_val);

    -- Full row parity against source heap table (EXCEPT both ways)
    ASSERT NOT EXISTS (SELECT * FROM public.m4_types_src EXCEPT ALL SELECT * FROM m4_schema.m4_types_custom),
        'src EXCEPT ALL fdw non-empty';
    ASSERT NOT EXISTS (SELECT * FROM m4_schema.m4_types_custom EXCEPT ALL SELECT * FROM public.m4_types_src),
        'fdw EXCEPT ALL src non-empty';
END $$;

-- 3. Manual CREATE FOREIGN TABLE: column subset/reordering, validation errors, read-only DML
CREATE FOREIGN TABLE m4_schema.m4_subset (
    vc character varying(16),
    i8 bigint,
    b boolean
) SERVER lamina_server OPTIONS (table_name 'm4_types');

DO $$
DECLARE
    sub_sum bigint;
BEGIN
    SELECT sum(i8) INTO sub_sum FROM m4_schema.m4_subset WHERE b = true;
    ASSERT sub_sum = '-9223372036854775808'::bigint, format('unexpected subset sum: %s', sub_sum);

    -- Read-only DML must fail
    BEGIN
        INSERT INTO m4_schema.m4_subset VALUES ('x', 1, true);
        RAISE EXCEPTION 'expected INSERT on FDW to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        UPDATE m4_schema.m4_subset SET i8 = 0;
        RAISE EXCEPTION 'expected UPDATE on FDW to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        DELETE FROM m4_schema.m4_subset;
        RAISE EXCEPTION 'expected DELETE on FDW to fail';
    EXCEPTION WHEN others THEN NULL;
    END;

    -- Invalid options / missing table / bad column / bad type must fail cleanly
    BEGIN
        CREATE FOREIGN TABLE m4_schema.bad_no_opt (i8 bigint) SERVER lamina_server;
        RAISE EXCEPTION 'expected missing table_name option to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        CREATE FOREIGN TABLE m4_schema.bad_bogus_opt (i8 bigint) SERVER lamina_server OPTIONS (table_name 'm4_types', bogus_opt '1');
        RAISE EXCEPTION 'expected bogus_opt to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        PERFORM lamina.create_foreign_table('no_such_lamina_tbl');
        RAISE EXCEPTION 'expected missing lamina table to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        PERFORM lamina.create_foreign_table('m4_types', 'm4_types_custom', 'm4_schema');
        RAISE EXCEPTION 'expected duplicate foreign table to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
END $$;

CREATE FOREIGN TABLE m4_schema.bad_col (no_such_col bigint) SERVER lamina_server OPTIONS (table_name 'm4_types');
CREATE FOREIGN TABLE m4_schema.bad_type (t integer) SERVER lamina_server OPTIONS (table_name 'm4_types');
CREATE FOREIGN TABLE m4_schema.bad_tbl (i8 bigint) SERVER lamina_server OPTIONS (table_name 'no_such_lamina_tbl');
DO $$
BEGIN
    BEGIN
        PERFORM * FROM m4_schema.bad_col;
        RAISE EXCEPTION 'expected nonexistent column to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        PERFORM * FROM m4_schema.bad_type;
        RAISE EXCEPTION 'expected incompatible column type to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
    BEGIN
        PERFORM * FROM m4_schema.bad_tbl;
        RAISE EXCEPTION 'expected missing lamina table to fail';
    EXCEPTION WHEN others THEN NULL;
    END;
END $$;

-- 4. Empty table (0 rows) & >10,000 rows streaming, PREPARE/EXECUTE, CURSOR, NestedLoop rescan, EXPLAIN
CREATE TABLE public.m4_empty_src (id bigint, tag text);
SELECT lamina.convert_table('public.m4_empty_src', 'm4_empty');

CREATE TABLE public.m4_stream_src AS
SELECT
    i::bigint AS id,
    (i % 11)::integer AS grp,
    'tag_' || (i % 5)::text AS tag,
    (i * 0.5)::double precision AS val
FROM generate_series(1, 12000) AS i;
SELECT lamina.convert_table_sorted('public.m4_stream_src', 'm4_stream', ARRAY['id']);

CREATE TABLE public.m4_dim (id bigint, label text);
INSERT INTO public.m4_dim VALUES (5000, 'five_k'), (9000, 'nine_k');

PREPARE fdw_param_q(bigint) AS SELECT id, tag FROM public.m4_stream WHERE id = $1;

DO $$
DECLARE
    empty_cnt bigint;
    stream_cnt bigint;
    stream_sum bigint;
    c_fetch_cnt int := 0;
    rec record;
    nl_cnt int;
    exp_text text;
    exp_json jsonb;
BEGIN
    SELECT count(*) INTO empty_cnt FROM public.m4_empty;
    ASSERT empty_cnt = 0, format('expected 0 rows on empty FDW table, got %s', empty_cnt);

    -- > 10,000 rows streaming
    SELECT count(*), sum(id) INTO stream_cnt, stream_sum FROM public.m4_stream;
    ASSERT stream_cnt = 12000, format('expected 12000 streamed rows, got %s', stream_cnt);
    ASSERT stream_sum = 72006000, format('expected sum 72006000, got %s', stream_sum);

    -- PREPARE / EXECUTE
    FOR rec IN EXECUTE 'EXECUTE fdw_param_q(8500)' LOOP
        ASSERT rec.id = 8500 AND rec.tag = 'tag_0', 'prepared statement result mismatch';
    END LOOP;

    -- Cursor incremental FETCH
    DECLARE
        fdw_cur CURSOR FOR SELECT id FROM public.m4_stream ORDER BY id;
    BEGIN
        OPEN fdw_cur;
        LOOP
            FETCH NEXT FROM fdw_cur INTO rec;
            EXIT WHEN NOT FOUND OR c_fetch_cnt >= 15;
            c_fetch_cnt := c_fetch_cnt + 1;
            ASSERT rec.id = c_fetch_cnt, format('cursor row mismatch at %s: %s', c_fetch_cnt, rec.id);
        END LOOP;
        CLOSE fdw_cur;
        ASSERT c_fetch_cnt = 15, 'cursor fetch count mismatch';
    END;

    -- NestedLoop ReScanForeignScan
    SET LOCAL enable_hashjoin = off;
    SET LOCAL enable_mergejoin = off;
    SELECT count(*) INTO nl_cnt
    FROM public.m4_dim d
    JOIN public.m4_stream s ON s.id = d.id;
    ASSERT nl_cnt = 2, format('expected 2 rows in NestedLoop join, got %s', nl_cnt);
    RESET enable_hashjoin;
    RESET enable_mergejoin;

    -- Savepoint error pin cleanup check
    BEGIN
        PERFORM count(*) FROM public.m4_stream WHERE 1 / (id - id) = 0;
        RAISE EXCEPTION 'expected division by zero';
    EXCEPTION WHEN division_by_zero THEN
        NULL;
    END;
    SELECT count(*) INTO stream_cnt FROM public.m4_stream;
    ASSERT stream_cnt = 12000, 'post-savepoint-abort FDW query failed';
END $$;
DEALLOCATE fdw_param_q;

-- Verify EXPLAIN text & JSON output directly via psql variables / SQL functions
CREATE FUNCTION pg_temp.explain_text(sql text) RETURNS text AS $$
DECLARE
    r record;
    out_txt text := '';
BEGIN
    FOR r IN EXECUTE 'EXPLAIN (COSTS OFF) ' || sql LOOP
        out_txt := out_txt || r."QUERY PLAN" || E'\n';
    END LOOP;
    RETURN out_txt;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION pg_temp.explain_analyze_text(sql text) RETURNS text AS $$
DECLARE
    r record;
    out_txt text := '';
BEGIN
    FOR r IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF) ' || sql LOOP
        out_txt := out_txt || r."QUERY PLAN" || E'\n';
    END LOOP;
    RETURN out_txt;
END;
$$ LANGUAGE plpgsql;

CREATE FUNCTION pg_temp.explain_json(sql text) RETURNS jsonb AS $$
DECLARE
    r record;
BEGIN
    FOR r IN EXECUTE 'EXPLAIN (FORMAT JSON, COSTS OFF) ' || sql LOOP
        RETURN r."QUERY PLAN"::jsonb;
    END LOOP;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DO $$
DECLARE
    t text;
    j jsonb;
    plan_node jsonb;
BEGIN
    t := pg_temp.explain_text('SELECT * FROM public.m4_stream WHERE id = 9000');
    ASSERT t LIKE '%Lamina Path: fast_path%', format('expected fast_path in:\n%s', t);
    ASSERT t LIKE '%Granules Scanned: 1%', format('expected Granules Scanned: 1 in:\n%s', t);
    ASSERT t LIKE '%Granules Pruned: 1%', format('expected Granules Pruned: 1 in:\n%s', t);

    t := pg_temp.explain_analyze_text('SELECT * FROM public.m4_stream WHERE id = 9000');
    ASSERT t LIKE '%Lamina Path: fast_path%', format('expected fast_path in analyze:\n%s', t);
    ASSERT t LIKE '%Granules Scanned: 1%', format('expected Granules Scanned: 1 in analyze:\n%s', t);

    t := pg_temp.explain_text('SELECT * FROM public.m4_stream WHERE id + 1 = 9001');
    ASSERT t LIKE '%Lamina Path: generic%', format('expected generic in:\n%s', t);

    t := pg_temp.explain_text('SELECT count(*) FROM public.m4_stream');
    ASSERT t LIKE '%Lamina Path: metadata_only%', format('expected metadata_only in:\n%s', t);
    ASSERT t LIKE '%Granules Scanned: 0%', format('expected Granules Scanned: 0 in:\n%s', t);

    j := pg_temp.explain_json('SELECT * FROM public.m4_stream WHERE id = 9000');
    plan_node := j->0->'Plan';
    ASSERT plan_node->>'Lamina Path' = 'fast_path', format('JSON Lamina Path mismatch: %s', plan_node::text);
    ASSERT (plan_node->>'Granules Scanned')::int = 1, format('JSON Granules Scanned mismatch: %s', plan_node::text);
    ASSERT (plan_node->>'Granules Pruned')::int >= 1, format('JSON Granules Pruned mismatch: %s', plan_node::text);
    ASSERT (plan_node->>'Granules Total')::int = 2, format('JSON Granules Total mismatch: %s', plan_node::text);
    ASSERT (plan_node->>'Parts Scanned')::int = 1, format('JSON Parts Scanned mismatch: %s', plan_node::text);
    ASSERT (plan_node->>'Parts Pruned')::int = 0, format('JSON Parts Pruned mismatch: %s', plan_node::text);
END $$;

-- 5. Non-superuser (NOSUPERUSER) access, server ACL enforcement, & SecCtxGuard isolation
CREATE ROLE lamina_m4_bi NOSUPERUSER LOGIN;
GRANT USAGE ON SCHEMA m4_schema TO lamina_m4_bi;
GRANT CREATE ON SCHEMA m4_schema TO lamina_m4_bi;
GRANT SELECT ON m4_schema.m4_types_custom TO lamina_m4_bi;
GRANT SELECT ON public.m4_stream TO lamina_m4_bi;
GRANT SELECT ON public.m4_empty TO lamina_m4_bi;

DO $$
DECLARE
    cnt bigint;
    exp_t text;
    is_super boolean;
BEGIN
    SET LOCAL ROLE lamina_m4_bi;

    -- Positive: typed SELECT, JOIN, GROUP BY, EXPLAIN, EXPLAIN ANALYZE, empty table, Userset GUC
    SELECT count(*) INTO cnt FROM public.m4_stream WHERE id > 10000;
    ASSERT cnt = 2000, format('nonsuperuser filtered count mismatch: %s', cnt);
    SELECT count(*) INTO cnt FROM public.m4_empty;
    ASSERT cnt = 0, 'nonsuperuser empty table count mismatch';
    SELECT count(*) INTO cnt FROM m4_schema.m4_types_custom a JOIN m4_schema.m4_types_custom b ON a.b = b.b;
    ASSERT cnt = 5, format('nonsuperuser self-join count mismatch: %s', cnt);

    EXECUTE 'SET LOCAL lamina.query_workers = 2';
    exp_t := pg_temp.explain_text('SELECT * FROM public.m4_stream WHERE id = 9000');
    ASSERT exp_t LIKE '%Lamina Path: fast_path%', 'nonsuperuser EXPLAIN failed';
    exp_t := pg_temp.explain_analyze_text('SELECT * FROM public.m4_stream WHERE id = 9000');
    ASSERT exp_t LIKE '%Lamina Path: fast_path%', 'nonsuperuser EXPLAIN ANALYZE failed';

    -- Negative: CREATE FOREIGN TABLE without USAGE ON FOREIGN SERVER lamina_server must fail
    BEGIN
        CREATE FOREIGN TABLE m4_schema.ungranted_ft (id bigint) SERVER lamina_server OPTIONS (table_name 'm4_stream');
        RAISE EXCEPTION 'expected CREATE FOREIGN TABLE without server USAGE to fail';
    EXCEPTION WHEN insufficient_privilege THEN
        NULL;
    END;

    -- Negative: lamina.* catalog tables & functions must remain denied
    BEGIN
        PERFORM * FROM lamina.tables;
        RAISE EXCEPTION 'expected lamina.tables to be denied';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM * FROM lamina.query('SELECT count(*) FROM m4_stream');
        RAISE EXCEPTION 'expected lamina.query to be denied';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM * FROM lamina.explain('SELECT count(*) FROM m4_stream');
        RAISE EXCEPTION 'expected lamina.explain to be denied';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM lamina.create_foreign_table('m4_stream', 'ungranted_ft2', 'm4_schema');
        RAISE EXCEPTION 'expected lamina.create_foreign_table to be denied';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    -- Error inside SAVEPOINT must restore SecCtxGuard cleanly
    BEGIN
        PERFORM count(*) FROM public.m4_stream WHERE 1 / (id - id) = 0;
        RAISE EXCEPTION 'expected division by zero';
    EXCEPTION WHEN division_by_zero THEN
        NULL;
    END;
    SELECT usesuper INTO is_super FROM pg_catalog.pg_user WHERE usename = current_user;
    ASSERT NOT is_super, 'role must remain NOSUPERUSER after error';
    BEGIN
        PERFORM * FROM lamina.tables;
        RAISE EXCEPTION 'expected lamina.tables still denied after error';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;

    RESET ROLE;
END $$;

-- Granting USAGE ON FOREIGN SERVER allows NOSUPERUSER to create & query own foreign table
GRANT USAGE ON FOREIGN SERVER lamina_server TO lamina_m4_bi;
DO $$
DECLARE
    cnt bigint;
BEGIN
    SET LOCAL ROLE lamina_m4_bi;
    CREATE FOREIGN TABLE m4_schema.bi_manual (id bigint, tag text) SERVER lamina_server OPTIONS (table_name 'm4_stream');
    SELECT count(*) INTO cnt FROM m4_schema.bi_manual WHERE id <= 100;
    ASSERT cnt = 100, format('nonsuperuser manual foreign table count mismatch: %s', cnt);
    RESET ROLE;
END $$;

-- 6. Adversarial soundness regressions: bpchar RelabelType/mismatch, nondeterministic ICU collation, custom operator, 0-col FT
CREATE TABLE public.m4_bpchar_src (id integer, t text, ch character(4));
INSERT INTO public.m4_bpchar_src VALUES
    (1, 'ab  ', 'ab'),
    (2, 'ab',   'xy'),
    (3, 'cd  ', 'ab  ');
SELECT lamina.convert_table_sorted('public.m4_bpchar_src', 'm4_bpchar', ARRAY['id']);
CREATE FOREIGN TABLE m4_schema.m4_bpchar_mismatch (
    id integer,
    t character(4),
    ch text
) SERVER lamina_server OPTIONS (table_name 'm4_bpchar');

CREATE COLLATION m4_schema.ci_icu (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
CREATE TABLE public.m4_coll_src (id integer, t text);
INSERT INTO public.m4_coll_src VALUES (1, 'hello'), (2, 'world');
SELECT lamina.convert_table_sorted('public.m4_coll_src', 'm4_coll', ARRAY['id']);

CREATE FUNCTION m4_schema.rev_lt(bigint, bigint) RETURNS boolean AS $$ BEGIN RETURN $1 > $2; END; $$ LANGUAGE plpgsql IMMUTABLE STRICT;
CREATE FUNCTION m4_schema.ne_eq(bigint, bigint) RETURNS boolean AS $$ BEGIN RETURN $1 <> $2; END; $$ LANGUAGE plpgsql IMMUTABLE STRICT;
CREATE OPERATOR public.< (LEFTARG = bigint, RIGHTARG = bigint, PROCEDURE = m4_schema.rev_lt);
CREATE OPERATOR public.= (LEFTARG = bigint, RIGHTARG = bigint, PROCEDURE = m4_schema.ne_eq);

CREATE FOREIGN TABLE m4_schema.m4_zerocol () SERVER lamina_server OPTIONS (table_name 'm4_stream');

DO $$
DECLARE
    cnt bigint;
    exp_t text;
BEGIN
    -- 6a. text::bpchar RelabelType must NOT false-prune 'ab  '
    SELECT count(*) INTO cnt FROM public.m4_bpchar WHERE t::bpchar = 'ab'::bpchar;
    ASSERT cnt = 2, format('expected 2 rows for t::bpchar = ''ab'', got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM public.m4_bpchar WHERE t::bpchar = ''ab''::bpchar');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for bpchar RelabelType, got:\n%s', exp_t);

    -- 6b. Manual FT bpchar/text mismatch: SELECT works, predicate pushdown disabled (generic)
    SELECT count(*) INTO cnt FROM m4_schema.m4_bpchar_mismatch;
    ASSERT cnt = 3, format('expected 3 rows from mismatched FT, got %s', cnt);
    SELECT count(*) INTO cnt FROM m4_schema.m4_bpchar_mismatch WHERE ch <> 'ab';
    ASSERT cnt = 3, format('expected 3 rows for mismatched ch <> ''ab'', got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM m4_schema.m4_bpchar_mismatch WHERE ch <> ''ab''');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for mismatched FT ch <> ''ab'', got:\n%s', exp_t);
    SELECT count(*) INTO cnt FROM m4_schema.m4_bpchar_mismatch WHERE t = 'ab'::bpchar;
    ASSERT cnt = 2, format('expected 2 rows for mismatched t = ''ab''::bpchar, got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM m4_schema.m4_bpchar_mismatch WHERE t = ''ab''::bpchar');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for mismatched FT t = ''ab'', got:\n%s', exp_t);

    -- 6c. Nondeterministic ICU collation must NOT false-prune =, <>, IN, NOT (<>)
    SELECT count(*) INTO cnt FROM public.m4_coll WHERE t = 'HELLO' COLLATE m4_schema.ci_icu;
    ASSERT cnt = 1, format('expected 1 row for ci_icu =, got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM public.m4_coll WHERE t = ''HELLO'' COLLATE m4_schema.ci_icu');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for ci_icu =, got:\n%s', exp_t);
    SELECT count(*) INTO cnt FROM public.m4_coll WHERE t <> 'HELLO' COLLATE m4_schema.ci_icu;
    ASSERT cnt = 1, format('expected 1 row for ci_icu <>, got %s', cnt);
    SELECT count(*) INTO cnt FROM public.m4_coll WHERE t IN ('HELLO' COLLATE m4_schema.ci_icu);
    ASSERT cnt = 1, format('expected 1 row for ci_icu IN, got %s', cnt);
    SELECT count(*) INTO cnt FROM public.m4_coll WHERE NOT (t <> 'HELLO' COLLATE m4_schema.ci_icu);
    ASSERT cnt = 1, format('expected 1 row for NOT (ci_icu <>), got %s', cnt);
    -- Deterministic C collation remains fast_path
    exp_t := pg_temp.explain_text('SELECT id FROM public.m4_coll WHERE t = ''hello'' COLLATE "C"');
    ASSERT exp_t LIKE '%Lamina Path: fast_path%', format('expected fast_path for C collation =, got:\n%s', exp_t);

    -- 6d. Custom non-catalog operators must NOT be pushed down
    SELECT count(*) INTO cnt FROM public.m4_stream WHERE id OPERATOR(public.<) 11998;
    ASSERT cnt = 2, format('expected 2 rows for custom operator public.<, got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM public.m4_stream WHERE id OPERATOR(public.<) 11998');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for custom operator public.<, got:\n%s', exp_t);
    SELECT count(*) INTO cnt FROM public.m4_stream WHERE id OPERATOR(public.=) ANY(ARRAY[12000::bigint]);
    ASSERT cnt = 11999, format('expected 11999 rows for custom operator public.= ANY, got %s', cnt);
    exp_t := pg_temp.explain_text('SELECT id FROM public.m4_stream WHERE id OPERATOR(public.=) ANY(ARRAY[12000::bigint])');
    ASSERT exp_t LIKE '%Lamina Path: generic%', format('expected generic for custom operator public.= ANY, got:\n%s', exp_t);

    -- 6e. Zero-column foreign table count(*)
    SELECT count(*) INTO cnt FROM m4_schema.m4_zerocol;
    ASSERT cnt = 12000, format('expected 12000 rows from 0-col FT, got %s', cnt);
END $$;

-- Cleanup M4 test objects
DROP OPERATOR public.< (bigint, bigint);
DROP OPERATOR public.= (bigint, bigint);
REVOKE USAGE ON FOREIGN SERVER lamina_server FROM lamina_m4_bi;
DROP SCHEMA m4_schema CASCADE;
DROP OWNED BY lamina_m4_bi CASCADE;
DROP ROLE lamina_m4_bi;
DROP FOREIGN TABLE IF EXISTS public.m4_coll;
DROP FOREIGN TABLE IF EXISTS public.m4_bpchar;
DROP FOREIGN TABLE IF EXISTS public.m4_stream;
DROP FOREIGN TABLE IF EXISTS public.m4_empty;
DROP FOREIGN TABLE IF EXISTS public.m4_types;
DELETE FROM lamina.tables WHERE name IN ('m4_collide', 'm4_types', 'm4_empty', 'm4_stream', 'm4_bpchar', 'm4_coll');
DROP TABLE public.m4_coll_src;
DROP TABLE public.m4_bpchar_src;
DROP TABLE public.m4_dim;
DROP TABLE public.m4_stream_src;
DROP TABLE public.m4_empty_src;
DROP TABLE public.m4_types_src;
DROP TABLE public.m4_collide;
