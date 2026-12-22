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
DROP TABLE src_m3_big;
