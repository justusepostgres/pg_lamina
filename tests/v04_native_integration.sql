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

-- Finding #13: Reject TABLESAMPLE and table column alias lists instead of silently ignoring them
DO $$
DECLARE
    v_sql text;
    v_err text;
BEGIN
    FOR v_sql IN
        SELECT unnest(ARRAY[
            'SELECT count(*) FROM events TABLESAMPLE SYSTEM (10)',
            'SELECT count(*) FROM events TABLESAMPLE BERNOULLI (50)',
            'SELECT count(*) FROM events TABLESAMPLE SYSTEM (10) REPEATABLE (1)',
            'WITH c AS (SELECT id FROM events TABLESAMPLE SYSTEM (10)) SELECT count(*) FROM c',
            'SELECT id FROM events WHERE id IN (SELECT id FROM events TABLESAMPLE SYSTEM (10))'
        ])
    LOOP
        BEGIN
            PERFORM * FROM lamina.query(v_sql);
            RAISE EXCEPTION 'expected TABLESAMPLE query to fail: %', v_sql;
        EXCEPTION WHEN OTHERS THEN
            v_err := SQLERRM;
            IF position('TABLESAMPLE' in v_err) = 0 THEN
                RAISE EXCEPTION 'expected TABLESAMPLE diagnostic for %, got: %', v_sql, v_err;
            END IF;
        END;

        BEGIN
            PERFORM lamina.profile_query(v_sql);
            RAISE EXCEPTION 'expected profile_query TABLESAMPLE to fail: %', v_sql;
        EXCEPTION WHEN OTHERS THEN
            v_err := SQLERRM;
            IF position('TABLESAMPLE' in v_err) = 0 THEN
                RAISE EXCEPTION 'expected profile_query TABLESAMPLE diagnostic for %, got: %', v_sql, v_err;
            END IF;
        END;
    END LOOP;

    BEGIN
        PERFORM * FROM lamina.query('SELECT x FROM events AS e(x)');
        RAISE EXCEPTION 'expected column alias list query to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('table column alias lists' in v_err) = 0 THEN
            RAISE EXCEPTION 'expected table column alias lists diagnostic, got: %', v_err;
        END IF;
    END;

    BEGIN
        PERFORM lamina.profile_query('SELECT x FROM events AS e(x)');
        RAISE EXCEPTION 'expected profile_query column alias list to fail';
    EXCEPTION WHEN OTHERS THEN
        v_err := SQLERRM;
        IF position('table column alias lists' in v_err) = 0 THEN
            RAISE EXCEPTION 'expected profile_query column alias lists diagnostic, got: %', v_err;
        END IF;
    END;

    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM events WHERE url <> ''tablesample''') q) = '4',
        'literal string tablesample should remain valid';
END $$;
