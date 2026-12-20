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
