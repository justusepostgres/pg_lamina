\set ON_ERROR_STOP on

CREATE EXTENSION pg_lamina;

CREATE TABLE public.orders_heap (
    id bigint,
    region text,
    code varchar(16),
    flag boolean,
    qty smallint,
    bucket integer,
    amount double precision,
    order_date date,
    created_at timestamp
);

INSERT INTO public.orders_heap VALUES
    (1, 'west',  'A1', true,  2, 10, 25.5, '2026-01-01', '2026-01-01 10:00:00'),
    (2, 'east',  'B2', false, 5, 20, 40.0, '2026-01-02', '2026-01-02 11:30:00'),
    (3, 'west',  'C3', true,  1, 10, 15.0, '2026-01-03', '2026-01-03 09:15:00'),
    (4, 'north', NULL, NULL,  3, 30, NULL, '2026-01-04', '2026-01-04 08:00:00');

-- 1. Transactional rollback must discard conversion, delta table, and triggers
BEGIN;
SELECT lamina.convert_table('public.orders_heap', 'rolled_back_orders');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM rolled_back_orders') q) = '4',
        'uncommitted convert_table count mismatch';
END $$;
ROLLBACK;

DO $$ BEGIN
    ASSERT NOT EXISTS (SELECT 1 FROM lamina.tables WHERE name = 'rolled_back_orders'),
        'rolled back table should not exist';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'public.orders_heap'::regclass AND tgname LIKE '_lamina_%'
    ), 'rolled back triggers should not exist';
END $$;

-- 2. Sorted heap table conversion
SELECT lamina.convert_table_sorted('public.orders_heap', 'orders', ARRAY['region', 'id']);

DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'orders') = 4,
        'lamina.tables.row_count mismatch';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '4',
        'initial count(*) mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) AS s FROM orders WHERE region = ''west''') q)::double precision = 40.5,
        'initial filtered sum mismatch';
    ASSERT (SELECT pending_inserts FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders') = 0,
        'initial pending_inserts should be 0';
    ASSERT (SELECT NOT needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders'),
        'initial needs_rebuild should be false';
END $$;

-- 3. INSERT into heap table -> incremental delta flush via reconcile_table
INSERT INTO public.orders_heap VALUES
    (5, 'south', 'D4', true,  4, 40, 50.0, '2026-01-05', '2026-01-05 12:00:00'),
    (6, 'west',  'E5', false, 2, 10, 10.0, '2026-01-06', '2026-01-06 14:00:00');

DO $$ BEGIN
    ASSERT (SELECT pending_inserts FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders') = 2,
        'pending_inserts should be 2 after INSERT';
    ASSERT (SELECT NOT needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders'),
        'INSERT alone should not set needs_rebuild';
END $$;

SELECT lamina.reconcile_table('orders');

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '6',
        'count(*) after incremental insert flush mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) AS s FROM orders WHERE region = ''west''') q)::double precision = 50.5,
        'sum(amount) after incremental insert flush mismatch';
    ASSERT (SELECT count(*) FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'orders') = 2,
        'incremental flush should have added a 2nd part';
    ASSERT (SELECT pending_inserts FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders') = 0,
        'pending_inserts should reset to 0 after flush';
END $$;

-- 4. UPDATE on heap table -> needs_rebuild -> atomic part swap via reconcile_table
UPDATE public.orders_heap SET amount = 100.0, region = 'west' WHERE id = 2;

DO $$ BEGIN
    ASSERT (SELECT needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'orders'),
        'UPDATE should set needs_rebuild = true';
END $$;

SELECT lamina.reconcile_table('orders');

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders WHERE region = ''west''') q) = '4',
        'west count after UPDATE reconcile mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) AS s FROM orders WHERE region = ''west''') q)::double precision = 150.5,
        'west sum after UPDATE reconcile mismatch';
    ASSERT (SELECT count(*) FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'orders') = 1,
        'rebuild should produce 1 clean part';
    ASSERT (SELECT min(p.part_id) FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'orders') >= 2,
        'rebuild part_id must be monotonically increasing';
END $$;

-- 5. DELETE on heap table -> reconcile_table
DELETE FROM public.orders_heap WHERE id IN (1, 4);
SELECT lamina.reconcile_table('orders');

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '4',
        'count(*) after DELETE reconcile mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(id) AS s FROM orders') q) = '16',
        'sum(id) after DELETE reconcile mismatch';
END $$;

-- 6. append_table + compact_table
CREATE TABLE public.orders_batch (LIKE public.orders_heap);
INSERT INTO public.orders_batch VALUES
    (7, 'east', 'F6', true, 1, 20, 30.0, '2026-01-07', '2026-01-07 15:00:00');
SELECT lamina.append_table('public.orders_batch', 'orders', 'drop');

DO $$ BEGIN
    ASSERT to_regclass('public.orders_batch') IS NULL,
        'append_table with drop should drop staging table';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '5',
        'count(*) after append_table mismatch';
END $$;

-- compact_table preserves appended rows alongside linked heap source (4 heap rows + 1 appended row = 5)
SELECT lamina.compact_table('orders');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '5',
        'count(*) after compact_table mismatch';
END $$;

-- 7. TRUNCATE on heap table -> reconcile_table -> 0 source rows, 1 preserved appended row
TRUNCATE TABLE public.orders_heap;
SELECT lamina.reconcile_table('orders');

DO $$ BEGIN
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'orders') = 1,
        'row_count after TRUNCATE reconcile should preserve 1 appended row';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders') q) = '1',
        'count(*) after TRUNCATE reconcile should preserve 1 appended row';
END $$;

-- 8. DELETE FROM lamina.tables -> cleanup trigger removes triggers and delta table
DELETE FROM lamina.tables WHERE name = 'orders';

DO $$ BEGIN
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'public.orders_heap'::regclass AND tgname LIKE '_lamina_%'
    ), 'cleanup trigger should drop source triggers';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'lamina' AND c.relname LIKE '_delta_%'
    ), 'cleanup trigger should drop delta table';
END $$;

-- 9. Bug #1 regression: savepoint rollback on DELETE / rebuild reconcile_table / PL/pgSQL EXCEPTION
INSERT INTO public.orders_heap VALUES
    (10, 'west', 'G1', true, 1, 10, 20.0, '2026-01-10', '2026-01-10 10:00:00'),
    (11, 'east', 'G2', false, 2, 20, 30.0, '2026-01-11', '2026-01-11 11:00:00');
SELECT lamina.convert_table('public.orders_heap', 'orders_sp');

BEGIN;
SAVEPOINT sp_del;
DELETE FROM lamina.tables WHERE name = 'orders_sp';
ROLLBACK TO SAVEPOINT sp_del;
COMMIT;

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_sp') q) = '2',
        'orders_sp live files must survive savepoint rollback of DELETE';
END $$;

UPDATE public.orders_heap SET amount = 99.0 WHERE id = 10;

BEGIN;
SAVEPOINT sp_reb;
SELECT lamina.reconcile_table('orders_sp');
ROLLBACK TO SAVEPOINT sp_reb;
COMMIT;

DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_sp') q) = '2',
        'orders_sp live files must survive savepoint rollback of rebuild reconcile_table';
END $$;

SELECT lamina.reconcile_table('orders_sp');
DO $$ BEGIN
    ASSERT (SELECT q->>'a' FROM lamina.query('SELECT amount AS a FROM orders_sp WHERE id = 10') q)::double precision = 99.0,
        'subsequent reconcile_table must succeed without os error 66';
END $$;

-- Nested savepoints + retry after rollback + PL/pgSQL EXCEPTION
UPDATE public.orders_heap SET amount = 105.0 WHERE id = 10;
BEGIN;
SAVEPOINT sp_outer;
SAVEPOINT sp_inner;
SELECT lamina.reconcile_table('orders_sp');
RELEASE SAVEPOINT sp_inner;
ROLLBACK TO SAVEPOINT sp_outer;
SELECT lamina.reconcile_table('orders_sp');
RELEASE SAVEPOINT sp_outer;
COMMIT;

DO $$ BEGIN
    ASSERT (SELECT q->>'a' FROM lamina.query('SELECT amount AS a FROM orders_sp WHERE id = 10') q)::double precision = 105.0,
        'retry after nested savepoint rollback mismatch';
    BEGIN
        PERFORM lamina.reconcile_table('orders_sp');
        DELETE FROM lamina.tables WHERE name = 'orders_sp';
        RAISE EXCEPTION 'forced rollback';
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_sp') q) = '2',
        'PL/pgSQL EXCEPTION rollback must preserve orders_sp';
END $$;

-- 10. Bug #10 regression: TRUNCATE lamina.tables & DROP EXTENSION cleanup + same-tx / savepoint safety
BEGIN;
TRUNCATE lamina.tables CASCADE;
ROLLBACK;
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_sp') q) = '2',
        'rolled back TRUNCATE lamina.tables must preserve orders_sp';
END $$;

BEGIN;
SAVEPOINT s0;
TRUNCATE lamina.tables RESTART IDENTITY CASCADE;
SAVEPOINT s1;
SELECT lamina.convert_table('public.orders_heap', 'orders_inner');
ROLLBACK TO SAVEPOINT s0;
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT name FROM lamina.tables WHERE name = 'orders_sp') = 'orders_sp',
        'savepoint rollback of TRUNCATE + convert_table must preserve original orders_sp';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_sp') q) = '2';
END $$;

BEGIN;
TRUNCATE lamina.tables RESTART IDENTITY CASCADE;
SELECT lamina.convert_table('public.orders_heap', 'orders_same_tx');
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'orders_same_tx') = 1,
        'same-tx TRUNCATE RESTART IDENTITY + convert_table should reuse id 1';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_same_tx') q) = '2';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_same_tx') q
    ) = ARRAY[10, 11],
        'orders_same_tx column-data query mismatch';
END $$;

-- Savepoint stash/restore after querying inside savepoint (Bug #10 + raw.rs FD cache)
CREATE TABLE public.orders_tmp_3 (LIKE public.orders_heap);
INSERT INTO public.orders_tmp_3 VALUES
    (901, 'north', 'T1', true,  1, 10, 10.0, '2026-02-01', '2026-02-01 08:00:00'),
    (902, 'south', 'T2', false, 2, 20, 20.0, '2026-02-02', '2026-02-02 09:00:00'),
    (903, 'east',  'T3', true,  3, 30, 30.0, '2026-02-03', '2026-02-03 10:00:00');

BEGIN;
SAVEPOINT s_sp_raw;
TRUNCATE lamina.tables RESTART IDENTITY CASCADE;
SELECT lamina.convert_table('public.orders_tmp_3', 'orders_sp_tmp');
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'orders_sp_tmp') = 1,
        'savepoint TRUNCATE RESTART IDENTITY + convert_table should reuse id 1';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_sp_tmp') q
    ) = ARRAY[901, 902, 903],
        'inside-savepoint query mismatch';
END $$;
ROLLBACK TO SAVEPOINT s_sp_raw;
ROLLBACK;

DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_same_tx') q
    ) = ARRAY[10, 11],
        'orders_same_tx column-data query after savepoint stash/restore mismatch';
END $$;

-- Test 3D-raw: same-session TRUNCATE RESTART IDENTITY + convert_table with size growth
BEGIN;
TRUNCATE lamina.tables RESTART IDENTITY CASCADE;
SELECT lamina.convert_table('public.orders_tmp_3', 'orders_same_tx_grown');
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'orders_same_tx_grown') = 1,
        'Test 3D-raw should reuse id 1';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_same_tx_grown') q
    ) = ARRAY[901, 902, 903],
        'Test 3D-raw column-data query after size-growth reuse mismatch';
END $$;

BEGIN;
SAVEPOINT s_drop;
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina;
ROLLBACK TO SAVEPOINT s_drop;
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_same_tx_grown') q) = '3',
        'savepoint rollback of DROP EXTENSION must preserve live table files';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_same_tx_grown') q
    ) = ARRAY[901, 902, 903],
        'savepoint rollback of DROP EXTENSION column-data query mismatch';
END $$;

DROP EXTENSION pg_lamina CASCADE;
DO $$ BEGIN
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'public.orders_heap'::regclass AND tgname LIKE '_lamina_%'
    ), 'DROP EXTENSION CASCADE should remove source triggers';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_event_trigger
        WHERE evtname IN ('_lamina_ensure_loaded', '_lamina_table_rewrite', '_lamina_ddl_command_end')
    ), 'DROP EXTENSION CASCADE should remove all pg_lamina event triggers';
END $$;

CREATE EXTENSION pg_lamina;
SELECT lamina.convert_table('public.orders_heap', 'orders_reinstalled');
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'orders_reinstalled') = 1,
        'reinstalled extension should reuse id 1 cleanly';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM orders_reinstalled') q) = '2';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM orders_reinstalled') q
    ) = ARRAY[10, 11],
        'orders_reinstalled column-data query mismatch';
END $$;

-- Test 3H-2: same-session DROP EXTENSION CASCADE + CREATE EXTENSION + identical-size ID reuse
DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina;

CREATE TABLE public.reuse_old (id int, tag text);
INSERT INTO public.reuse_old VALUES (777, 'old1'), (888, 'old2'), (999, 'old3');
CREATE TABLE public.reuse_new (id int, tag text);
INSERT INTO public.reuse_new VALUES (111, 'new1'), (222, 'new2'), (333, 'new3');

SELECT lamina.convert_table('public.reuse_old', 'reuse_old');
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'reuse_old') = 1,
        'reuse_old should get id 1';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM reuse_old') q
    ) = ARRAY[777, 888, 999],
        'reuse_old query mismatch';
END $$;

DROP EXTENSION pg_lamina CASCADE;
CREATE EXTENSION pg_lamina;
SELECT lamina.convert_table('public.reuse_new', 'reuse_new');
DO $$ BEGIN
    ASSERT (SELECT id FROM lamina.tables WHERE name = 'reuse_new') = 1,
        'reuse_new should reuse id 1';
    ASSERT (
        SELECT array_agg((q->>'id')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id FROM reuse_new') q
    ) = ARRAY[111, 222, 333],
        'Test 3H-2 same-session DROP EXTENSION + CREATE EXTENSION identical-size reuse mismatch';
END $$;

-- 11. Bug #16 regression: schema evolution (DROP COLUMN, ADD COLUMN, ALTER TYPE, RENAME COLUMN)
CREATE TABLE public.schema_evol_heap (
    k1 int,
    k2 text,
    mid_col varchar(16),
    val double precision,
    tail_col int
);
INSERT INTO public.schema_evol_heap VALUES
    (1, 'alpha', 'M1', 10.5, 100),
    (2, 'beta',  'M2', 20.5, 200);
SELECT lamina.convert_table_sorted('public.schema_evol_heap', 'schema_evol', ARRAY['k1', 'k2']);

-- 11a. DROP COLUMN with pending_inserts == 0 (middle column) -> immediate reconcile rebuilds
ALTER TABLE public.schema_evol_heap DROP COLUMN mid_col;
SELECT lamina.reconcile_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '2',
        '11a count mismatch';
    BEGIN
        PERFORM lamina.query('SELECT mid_col FROM schema_evol');
        RAISE EXCEPTION 'expected dropped column mid_col query to fail';
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;
END $$;

-- 11b. DROP COLUMN (1 of 2 sort keys: k2) + immediate INSERT -> reconcile -> subsequent INSERT -> reconcile
ALTER TABLE public.schema_evol_heap DROP COLUMN k2;
INSERT INTO public.schema_evol_heap (k1, val, tail_col) VALUES (3, 30.5, 300);
DO $$ BEGIN
    ASSERT (SELECT needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'schema_evol'),
        '11b INSERT after DROP COLUMN should set needs_rebuild = true';
END $$;
SELECT lamina.reconcile_table('schema_evol');
INSERT INTO public.schema_evol_heap (k1, val, tail_col) VALUES (4, 40.5, 400);
SELECT lamina.reconcile_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'schema_evol') = ARRAY['k1'],
        '11b sort_keys should retain surviving sort key k1';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '4',
        '11b count mismatch after incremental INSERT';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(val) AS s FROM schema_evol') q)::double precision = 102.0,
        '11b sum mismatch';
END $$;

-- 11c. DROP remaining sort key (first column k1) with buffered pending_inserts > 0 -> reconcile
INSERT INTO public.schema_evol_heap (k1, val, tail_col) VALUES (5, 50.0, 500);
ALTER TABLE public.schema_evol_heap DROP COLUMN k1;
SELECT lamina.reconcile_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'schema_evol') IS NULL,
        '11c sort_keys should become NULL when all sort keys are dropped';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '5',
        '11c count mismatch with pending_inserts > 0 before DROP COLUMN';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(tail_col) AS s FROM schema_evol') q) = '1500',
        '11c sum mismatch without duplicate/lost buffered row';
END $$;

-- 11d. ADD COLUMN (nullable and with DEFAULT), ALTER TYPE, RENAME COLUMN + compact_table
ALTER TABLE public.schema_evol_heap ADD COLUMN note text DEFAULT 'init';
ALTER TABLE public.schema_evol_heap ALTER COLUMN tail_col TYPE bigint;
ALTER TABLE public.schema_evol_heap RENAME COLUMN val TO amount;
INSERT INTO public.schema_evol_heap (amount, tail_col, note) VALUES (60.0, 600, 'added');
SELECT lamina.reconcile_table('schema_evol');
INSERT INTO public.schema_evol_heap (amount, tail_col, note) VALUES (70.0, 700, 'next');
SELECT lamina.compact_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '7',
        '11d count mismatch';
    ASSERT (SELECT q->>'s' FROM lamina.query('SELECT sum(amount) AS s FROM schema_evol') q)::double precision = 282.0,
        '11d sum(amount) mismatch';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol WHERE note = ''init''') q) = '5',
        '11d ADD COLUMN DEFAULT value mismatch';
END $$;

-- 11e. UPDATE / DELETE / TRUNCATE + DROP COLUMN (last column)
UPDATE public.schema_evol_heap SET amount = 100.0 WHERE tail_col = 100;
DELETE FROM public.schema_evol_heap WHERE tail_col = 200;
ALTER TABLE public.schema_evol_heap DROP COLUMN note;
SELECT lamina.reconcile_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '6',
        '11e count after UPDATE/DELETE/DROP COLUMN mismatch';
END $$;

TRUNCATE TABLE public.schema_evol_heap;
ALTER TABLE public.schema_evol_heap DROP COLUMN tail_col;
SELECT lamina.reconcile_table('schema_evol');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM schema_evol') q) = '0',
        '11e 0-row count after TRUNCATE + DROP COLUMN mismatch';
    BEGIN
        PERFORM lamina.query('SELECT tail_col FROM schema_evol');
        RAISE EXCEPTION 'expected dropped column tail_col query on 0-row table to fail';
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;
END $$;

-- 11f. Dropping ALL remaining columns must fail cleanly on reconcile_table (0-column error)
ALTER TABLE public.schema_evol_heap DROP COLUMN amount;
DO $$
DECLARE
    msg text;
BEGIN
    BEGIN
        PERFORM lamina.reconcile_table('schema_evol');
        RAISE EXCEPTION 'expected zero-column reconcile_table to fail';
    EXCEPTION WHEN OTHERS THEN
        msg := SQLERRM;
        ASSERT position('zero-column' in msg) > 0,
            format('unexpected zero-column error: %s', msg);
    END;
END $$;

-- 11g. DROP COLUMN + ADD COLUMN same name & type (attnum change) + append_table differing attnums
-- Case 1 (B1a): DEFAULT 99 with pending_inserts == 0
CREATE TABLE public.h_b1a (a int, b int DEFAULT 10);
INSERT INTO public.h_b1a VALUES (1, 10), (2, 20);
SELECT lamina.convert_table('public.h_b1a', 'l_b1a');
ALTER TABLE public.h_b1a DROP COLUMN b;
ALTER TABLE public.h_b1a ADD COLUMN b int DEFAULT 99;
INSERT INTO public.h_b1a (a) VALUES (3);
DO $$ BEGIN
    ASSERT (SELECT needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'l_b1a'),
        '11g B1a INSERT after DROP+ADD same name/type must set needs_rebuild = true';
END $$;
SELECT lamina.reconcile_table('l_b1a');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'a')::int || ':' || COALESCE(q->>'b', 'NULL') ORDER BY (q->>'a')::int)
        FROM lamina.query('SELECT a, b FROM l_b1a ORDER BY a') q
    ) = ARRAY['1:99', '2:99', '3:99'],
        '11g B1a DROP+ADD DEFAULT mismatch';
END $$;

-- Case 2 (B1b): nullable ADD COLUMN with pending_inserts == 0
CREATE TABLE public.h_b1b (a int, b int DEFAULT 10);
INSERT INTO public.h_b1b VALUES (1, 10), (2, 20);
SELECT lamina.convert_table('public.h_b1b', 'l_b1b');
ALTER TABLE public.h_b1b DROP COLUMN b;
ALTER TABLE public.h_b1b ADD COLUMN b int;
INSERT INTO public.h_b1b VALUES (3, 30);
SELECT lamina.reconcile_table('l_b1b');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'a')::int || ':' || COALESCE(q->>'b', 'NULL') ORDER BY (q->>'a')::int)
        FROM lamina.query('SELECT a, b FROM l_b1b ORDER BY a') q
    ) = ARRAY['1:NULL', '2:NULL', '3:30'],
        '11g B1b DROP+ADD nullable mismatch';
END $$;

-- Case 3 (E3): pending_inserts > 0 buffered in _delta_<id> before DROP + ADD -> reconcile_table
CREATE TABLE public.h_e3 (a int, b int DEFAULT 10);
INSERT INTO public.h_e3 VALUES (1, 10);
SELECT lamina.convert_table('public.h_e3', 'l_e3');
INSERT INTO public.h_e3 VALUES (2, 20);
DO $$ BEGIN
    ASSERT (SELECT pending_inserts FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'l_e3') = 1,
        '11g E3 should buffer pending_inserts = 1';
END $$;
ALTER TABLE public.h_e3 DROP COLUMN b;
ALTER TABLE public.h_e3 ADD COLUMN b int DEFAULT 99;
SELECT lamina.reconcile_table('l_e3');
INSERT INTO public.h_e3 VALUES (3, 300);
SELECT lamina.reconcile_table('l_e3');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'a')::int || ':' || COALESCE(q->>'b', 'NULL') ORDER BY (q->>'a')::int)
        FROM lamina.query('SELECT a, b FROM l_e3 ORDER BY a') q
    ) = ARRAY['1:99', '2:99', '3:300'],
        '11g E3 DROP+ADD after buffered INSERT mismatch';
END $$;

-- Case 4: DROP + ADD same name & type on a sort_keys column
CREATE TABLE public.h_sk (a int, b int DEFAULT 10);
INSERT INTO public.h_sk VALUES (1, 20), (2, 10);
SELECT lamina.convert_table_sorted('public.h_sk', 'l_sk', ARRAY['b']);
ALTER TABLE public.h_sk DROP COLUMN b;
ALTER TABLE public.h_sk ADD COLUMN b int DEFAULT 99;
SELECT lamina.reconcile_table('l_sk');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'l_sk') = ARRAY['b'],
        '11g sort_keys should preserve re-added column b';
    ASSERT (
        SELECT array_agg((q->>'a')::int || ':' || (q->>'b')::int ORDER BY (q->>'a')::int)
        FROM lamina.query('SELECT a, b FROM l_sk ORDER BY a') q
    ) = ARRAY['1:99', '2:99'],
        '11g sort_keys DROP+ADD mismatch';
END $$;

-- Case 5: append_table across tables with differing attnums must still succeed
CREATE TABLE public.h_app_base (a int, drop_mid text, b int);
ALTER TABLE public.h_app_base DROP COLUMN drop_mid;
INSERT INTO public.h_app_base VALUES (1, 100);
SELECT lamina.convert_table('public.h_app_base', 'l_app_base');

CREATE TABLE public.h_app_stg (drop_first text, a int, b int);
ALTER TABLE public.h_app_stg DROP COLUMN drop_first;
INSERT INTO public.h_app_stg VALUES (2, 200);
SELECT lamina.append_table('public.h_app_stg', 'l_app_base', 'drop');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'a')::int || ':' || (q->>'b')::int ORDER BY (q->>'a')::int)
        FROM lamina.query('SELECT a, b FROM l_app_base ORDER BY a') q
    ) = ARRAY['1:100', '2:200'],
        '11g append_table with differing attnums mismatch';
END $$;

-- 12. Isolation level enforcement (Findings #2 & #7): REPEATABLE READ / SERIALIZABLE rejected, DML preserved
CREATE TABLE public.iso_src (id int, v text);
INSERT INTO public.iso_src VALUES (1, 'a'), (2, 'b');
SELECT lamina.convert_table('public.iso_src', 'iso_dst');
CREATE TABLE public.iso_stg (id int, v text);
INSERT INTO public.iso_stg VALUES (3, 'c');
INSERT INTO public.iso_src VALUES (4, 'd');

BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT 1;
DO $$
DECLARE
    msg text;
    stmt text;
    stmts text[] := ARRAY[
        'SELECT * FROM lamina.query(''SELECT count(*) FROM iso_dst'')',
        'SELECT * FROM lamina.profile_query(''SELECT count(*) FROM iso_dst'')',
        'SELECT lamina.convert_table(''public.iso_src'', ''iso_bad_rr'')',
        'SELECT lamina.convert_table_sorted(''public.iso_src'', ''iso_bad_rr2'', ARRAY[''id''])',
        'SELECT lamina.append_table(''public.iso_stg'', ''iso_dst'', ''keep'')',
        'SELECT lamina.reconcile_table(''iso_dst'')',
        'SELECT lamina.flush_table(''iso_dst'')',
        'SELECT lamina.compact_table(''iso_dst'')',
        'SELECT lamina.reconcile_all()'
    ];
BEGIN
    FOREACH stmt IN ARRAY stmts LOOP
        BEGIN
            EXECUTE stmt;
            RAISE EXCEPTION 'expected REPEATABLE READ failure for: %', stmt;
        EXCEPTION WHEN OTHERS THEN
            msg := SQLERRM;
            ASSERT position('READ COMMITTED' in msg) > 0,
                format('unexpected REPEATABLE READ error for %s: %s', stmt, msg);
        END;
    END LOOP;
END $$;
ROLLBACK;

BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT 1;
DO $$
DECLARE
    msg text;
    stmt text;
    stmts text[] := ARRAY[
        'SELECT * FROM lamina.query(''SELECT count(*) FROM iso_dst'')',
        'SELECT * FROM lamina.profile_query(''SELECT count(*) FROM iso_dst'')',
        'SELECT lamina.convert_table(''public.iso_src'', ''iso_bad_ser'')',
        'SELECT lamina.convert_table_sorted(''public.iso_src'', ''iso_bad_ser2'', ARRAY[''id''])',
        'SELECT lamina.append_table(''public.iso_stg'', ''iso_dst'', ''keep'')',
        'SELECT lamina.reconcile_table(''iso_dst'')',
        'SELECT lamina.flush_table(''iso_dst'')',
        'SELECT lamina.compact_table(''iso_dst'')',
        'SELECT lamina.reconcile_all()'
    ];
BEGIN
    FOREACH stmt IN ARRAY stmts LOOP
        BEGIN
            EXECUTE stmt;
            RAISE EXCEPTION 'expected SERIALIZABLE failure for: %', stmt;
        EXCEPTION WHEN OTHERS THEN
            msg := SQLERRM;
            ASSERT position('READ COMMITTED' in msg) > 0,
                format('unexpected SERIALIZABLE error for %s: %s', stmt, msg);
        END;
    END LOOP;
END $$;
ROLLBACK;

-- OLTP DML in REPEATABLE READ must still work via _ingest_trigger and reconcile under READ COMMITTED
BEGIN ISOLATION LEVEL REPEATABLE READ;
INSERT INTO public.iso_src VALUES (5, 'e');
COMMIT;
SELECT lamina.reconcile_table('iso_dst');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM iso_dst') q) = '4',
        '12 iso_dst count mismatch after REPEATABLE READ insert + READ COMMITTED reconcile';
END $$;

-- 13. Unique part generation & rollback/savepoint cache safety (Finding #5)
CREATE TABLE public.gen_src (id int, v text);
INSERT INTO public.gen_src VALUES (1, 'init');
SELECT lamina.convert_table('public.gen_src', 'gen_dst');
DO $$ BEGIN
    ASSERT (
        SELECT bool_and(p.rel_path ~ '_g[0-9A-Za-z_-]+$')
        FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
        WHERE t.name = 'gen_dst'
    ), '13 expected _g<gen> suffix in lamina.parts.rel_path';
END $$;

BEGIN;
SAVEPOINT sp_gen;
INSERT INTO public.gen_src VALUES (2, 'sp_stale');
SELECT lamina.reconcile_table('gen_dst');
SELECT p.rel_path AS sp_old_rel
FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
WHERE t.name = 'gen_dst' AND p.part_id = 1 \gset
-- Warm query caches on the savepoint part before rolling back
SELECT count(*) FROM lamina.query('SELECT id, v FROM gen_dst');
ROLLBACK TO SAVEPOINT sp_gen;
INSERT INTO public.gen_src VALUES (3, 'sp_fresh');
SELECT lamina.reconcile_table('gen_dst');
SELECT p.rel_path AS sp_new_rel
FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
WHERE t.name = 'gen_dst' AND p.part_id = 1 \gset
SELECT 1 / CASE WHEN :'sp_old_rel' <> '' AND :'sp_new_rel' <> '' AND :'sp_old_rel' <> :'sp_new_rel' THEN 1 ELSE 0 END AS gen_rel_path_changed;
COMMIT;
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'v') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, v FROM gen_dst ORDER BY id') q
    ) = ARRAY['1:init', '3:sp_fresh'],
        '13 savepoint rollback supplied stale data';
END $$;

-- Full ROLLBACK after UPDATE rebuild + query cache warm -> retry must return fresh data
BEGIN;
UPDATE public.gen_src SET v = 'aborted_rebuild' WHERE id = 1;
SELECT lamina.reconcile_table('gen_dst');
SELECT count(*) FROM lamina.query('SELECT id, v FROM gen_dst');
ROLLBACK;
UPDATE public.gen_src SET v = 'committed_rebuild' WHERE id = 1;
SELECT lamina.reconcile_table('gen_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'v') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, v FROM gen_dst ORDER BY id') q
    ) = ARRAY['1:committed_rebuild', '3:sp_fresh'],
        '13 full rollback supplied stale rebuild data';
END $$;

-- 14. Finding #1: Self-append guard and is_appended preservation across schema_changed rebuilds
CREATE TABLE public.self_app_src (id int, tag text);
INSERT INTO public.self_app_src VALUES (1, 'a'), (2, 'b');
SELECT lamina.convert_table('public.self_app_src', 'self_app_dst');

DO $$
DECLARE
    m text;
    mode text;
BEGIN
    FOREACH mode IN ARRAY ARRAY['drop', 'truncate', 'keep'] LOOP
        BEGIN
            PERFORM lamina.append_table('public.self_app_src'::regclass, 'self_app_dst', mode);
            RAISE EXCEPTION 'expected self-append rejection for mode %', mode;
        EXCEPTION WHEN OTHERS THEN
            m := SQLERRM;
            ASSERT position('cannot append linked source heap table' in m) > 0,
                format('unexpected self-append error for %s: %s', mode, m);
        END;
    END LOOP;
    ASSERT (SELECT count(*) FROM public.self_app_src) = 2,
        '14a self-append must leave linked source heap intact';
    ASSERT (SELECT row_count FROM lamina.tables WHERE name = 'self_app_dst') = 2,
        '14a self-append must leave row_count unchanged';
    ASSERT (SELECT source_relid FROM lamina.tables WHERE name = 'self_app_dst') = 'public.self_app_src'::regclass,
        '14a self-append must leave source_relid intact';
    ASSERT (SELECT count(*) FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'self_app_dst') = 1,
        '14a self-append must not add parts';
END $$;

-- External append to a detached table (source_relid IS NULL) still succeeds
CREATE TABLE public.det_src (id int, tag text);
INSERT INTO public.det_src VALUES (10, 'det');
SELECT lamina.convert_table('public.det_src', 'det_dst');
DROP TABLE public.det_src;
CREATE TABLE public.ext_stg (id int, tag text);
INSERT INTO public.ext_stg VALUES (20, 'ext');
SELECT lamina.append_table('public.ext_stg', 'det_dst', 'drop');
DO $$ BEGIN
    ASSERT (SELECT source_relid IS NULL FROM lamina.tables WHERE name = 'det_dst');
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'tag') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, tag FROM det_dst ORDER BY id') q
    ) = ARRAY['10:det', '20:ext'],
        '14a external append to detached table failed';
END $$;

-- 14b. is_appended preservation across ADD/DROP/RENAME/DROP+ADD/ALTER TYPE
CREATE TABLE public.app_evol_src (k1 int, k2 text, b int, d date, v varchar(8));
INSERT INTO public.app_evol_src VALUES
    (1, 'a', 10, '2026-01-01', 'hi'),
    (2, 'b', 20, '2026-01-02', 'lo');
SELECT lamina.convert_table_sorted('public.app_evol_src', 'app_evol_dst', ARRAY['k1', 'k2']);

CREATE TABLE public.app_evol_stg (k1 int, k2 text, b int, d date, v varchar(8));
INSERT INTO public.app_evol_stg VALUES
    (3, 'c', 30, '2026-01-03', 'ap1'),
    (4, 'd', NULL, '2026-01-04', 'ap2');
SELECT lamina.append_table('public.app_evol_stg', 'app_evol_dst', 'drop');

SELECT p.rel_path AS app_old_rel
FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
WHERE t.name = 'app_evol_dst' AND p.is_appended \gset

ALTER TABLE public.app_evol_src ADD COLUMN opt text;
ALTER TABLE public.app_evol_src ADD COLUMN tag text DEFAULT 'init';
ALTER TABLE public.app_evol_src ADD COLUMN nn_const int NOT NULL DEFAULT 99;
ALTER TABLE public.app_evol_src ADD COLUMN added_ts timestamp NOT NULL DEFAULT now();
ALTER TABLE public.app_evol_src DROP COLUMN k2;
ALTER TABLE public.app_evol_src DROP COLUMN b;
ALTER TABLE public.app_evol_src ADD COLUMN b int DEFAULT 777;
ALTER TABLE public.app_evol_src RENAME COLUMN v TO v_ren;
ALTER TABLE public.app_evol_src ALTER COLUMN k1 TYPE bigint;
ALTER TABLE public.app_evol_src ALTER COLUMN d TYPE timestamp;
ALTER TABLE public.app_evol_src ALTER COLUMN v_ren TYPE text;

SELECT lamina.reconcile_table('app_evol_dst');

SELECT p.rel_path AS app_new_rel
FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
WHERE t.name = 'app_evol_dst' AND p.is_appended \gset

SELECT 1 / CASE WHEN :'app_old_rel' <> '' AND :'app_new_rel' <> '' AND :'app_old_rel' <> :'app_new_rel' THEN 1 ELSE 0 END AS app_rel_migrated;

DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'app_evol_dst') = ARRAY['k1'],
        '14b surviving sort key k1 should be preserved';
    ASSERT (SELECT count(*) FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id WHERE t.name = 'app_evol_dst' AND p.is_appended) = 1,
        '14b migrated is_appended part should be marked is_appended = true';
    ASSERT (
        SELECT array_agg(
            (q->>'k1') || ':' || COALESCE(q->>'opt', '<null>') || ':' || (q->>'tag') || ':' ||
            (q->>'nn_const') || ':' || (q->>'b') || ':' || (q->>'v_ren')
            ORDER BY (q->>'k1')::bigint
        )
        FROM lamina.query('SELECT k1, opt, tag, nn_const, b, v_ren FROM app_evol_dst ORDER BY k1') q
    ) = ARRAY[
        '1:<null>:init:99:777:hi',
        '2:<null>:init:99:777:lo',
        '3:<null>:init:99:777:ap1',
        '4:<null>:init:99:777:ap2'
    ], '14b migrated query mismatch';
    ASSERT (
        SELECT bool_and((q->>'added_ts') IS NOT NULL AND (q->>'d') LIKE '2026-01-%')
        FROM lamina.query('SELECT added_ts, d FROM app_evol_dst') q
    ), '14b added_ts and Date32->TsMicro conversion mismatch';
END $$;

-- Subsequent DML DELETE rebuild still preserves migrated is_appended rows
DELETE FROM public.app_evol_src WHERE k1 = 1;
SELECT lamina.reconcile_table('app_evol_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'k1')::bigint ORDER BY (q->>'k1')::bigint)
        FROM lamina.query('SELECT k1 FROM app_evol_dst ORDER BY k1') q
    ) = ARRAY[2::bigint, 3, 4], '14b subsequent DELETE lost migrated is_appended rows';
END $$;

-- Cross-type SPI cast on is_appended parts (text -> integer)
CREATE TABLE public.app_cast_src (id int, s text);
INSERT INTO public.app_cast_src VALUES (1, '10');
SELECT lamina.convert_table('public.app_cast_src', 'app_cast_dst');
CREATE TABLE public.app_cast_stg (id int, s text);
INSERT INTO public.app_cast_stg VALUES (2, '200');
SELECT lamina.append_table('public.app_cast_stg', 'app_cast_dst', 'drop');
ALTER TABLE public.app_cast_src ALTER COLUMN s TYPE integer USING s::integer;
SELECT lamina.reconcile_table('app_cast_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'s')::int ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, s FROM app_cast_dst ORDER BY id') q
    ) = ARRAY['1:10', '2:200'], '14b cross-type SPI cast mismatch';
END $$;

-- 14c. Clean failure atomicity on NOT NULL without default, incompatible cast, and SET NOT NULL with NULLs
CREATE TABLE public.app_fail_src (id int, txt text);
INSERT INTO public.app_fail_src VALUES (1, '10');
SELECT lamina.convert_table('public.app_fail_src', 'app_fail_dst');
CREATE TABLE public.app_fail_stg (id int, txt text);
INSERT INTO public.app_fail_stg VALUES (2, 'not_a_number'), (3, NULL);
SELECT lamina.append_table('public.app_fail_stg', 'app_fail_dst', 'drop');

SELECT p.rel_path AS fail_orig_rel
FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
WHERE t.name = 'app_fail_dst' AND p.is_appended \gset

TRUNCATE public.app_fail_src;
ALTER TABLE public.app_fail_src ADD COLUMN req int NOT NULL;
DO $$
DECLARE m text;
BEGIN
    BEGIN
        PERFORM lamina.reconcile_table('app_fail_dst');
        RAISE EXCEPTION 'expected NOT NULL without default failure';
    EXCEPTION WHEN OTHERS THEN
        m := SQLERRM;
        ASSERT position('has no default value' in m) > 0, m;
    END;
END $$;
SELECT 1 / CASE WHEN (
    SELECT p.rel_path FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
    WHERE t.name = 'app_fail_dst' AND p.is_appended
) = :'fail_orig_rel' THEN 1 ELSE 0 END AS fail_nn_kept_old_part;

ALTER TABLE public.app_fail_src DROP COLUMN req;
INSERT INTO public.app_fail_src VALUES (1, '10');
ALTER TABLE public.app_fail_src ALTER COLUMN txt TYPE int USING txt::int;
DO $$
DECLARE m text;
BEGIN
    BEGIN
        PERFORM lamina.reconcile_table('app_fail_dst');
        RAISE EXCEPTION 'expected incompatible cast failure';
    EXCEPTION WHEN OTHERS THEN
        m := SQLERRM;
        ASSERT position('cannot migrate appended parts' in m) > 0, m;
    END;
END $$;
SELECT 1 / CASE WHEN (
    SELECT p.rel_path FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
    WHERE t.name = 'app_fail_dst' AND p.is_appended
) = :'fail_orig_rel' THEN 1 ELSE 0 END AS fail_cast_kept_old_part;

ALTER TABLE public.app_fail_src ALTER COLUMN txt TYPE text;
ALTER TABLE public.app_fail_src ALTER COLUMN txt SET NOT NULL, ADD COLUMN extra int DEFAULT 1;
DO $$
DECLARE m text;
BEGIN
    BEGIN
        PERFORM lamina.reconcile_table('app_fail_dst');
        RAISE EXCEPTION 'expected SET NOT NULL with NULLs in appended part to fail';
    EXCEPTION WHEN OTHERS THEN
        m := SQLERRM;
        ASSERT position('NOT NULL' in m) > 0, m;
    END;
END $$;
SELECT 1 / CASE WHEN (
    SELECT p.rel_path FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id
    WHERE t.name = 'app_fail_dst' AND p.is_appended
) = :'fail_orig_rel' THEN 1 ELSE 0 END AS fail_set_nn_kept_old_part;

-- 15. Finding #10: Heap rewrite & ALTER TABLE invalidation + #1/#10 combined
CREATE TABLE public.rew_src (id int, val text);
INSERT INTO public.rew_src VALUES (1, 'alpha'), (2, 'beta');
SELECT lamina.convert_table('public.rew_src', 'rew_dst');

-- 15a. Schema-preserving ALTER TABLE ... TYPE ... USING ...
ALTER TABLE public.rew_src ALTER COLUMN val TYPE text USING upper(val);
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild AND s.dirty_since IS NOT NULL FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst'),
        '15a text rewrite must mark needs_rebuild = true and dirty_since';
END $$;
SELECT lamina.reconcile_table('rew_dst');
DO $$ BEGIN
    ASSERT (SELECT NOT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst');
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM rew_dst ORDER BY id') q
    ) = ARRAY['1:ALPHA', '2:BETA'], '15a query returned stale values after text rewrite';
END $$;

ALTER TABLE public.rew_src ALTER COLUMN id TYPE int USING id * 10;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild AND s.dirty_since IS NOT NULL FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst'),
        '15a int rewrite must mark needs_rebuild = true';
END $$;
SELECT lamina.reconcile_table('rew_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM rew_dst ORDER BY id') q
    ) = ARRAY['10:ALPHA', '20:BETA'], '15a query returned stale values after int rewrite';
END $$;

-- 15b. Rolled-back ALTER TABLE and ROLLBACK TO SAVEPOINT
BEGIN;
ALTER TABLE public.rew_src ALTER COLUMN val TYPE text USING lower(val);
ROLLBACK;
BEGIN;
SAVEPOINT sp_rw;
ALTER TABLE public.rew_src ALTER COLUMN val TYPE text USING lower(val);
ROLLBACK TO SAVEPOINT sp_rw;
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT NOT s.needs_rebuild AND s.dirty_since IS NULL FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst'),
        '15b rolled-back ALTER TABLE must not leave needs_rebuild dirty';
    ASSERT (
        SELECT array_agg((q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM rew_dst ORDER BY id') q
    ) = ARRAY['ALPHA', 'BETA'];
END $$;

-- 15c. Non-rewriting ALTER TABLE (ADD/DROP/RENAME COLUMN, RENAME TO)
ALTER TABLE public.rew_src ADD COLUMN extra int DEFAULT 5;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst'),
        '15c ADD COLUMN must set needs_rebuild = true immediately';
END $$;
SELECT lamina.reconcile_table('rew_dst');
ALTER TABLE public.rew_src RENAME COLUMN extra TO extra2;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst'),
        '15c RENAME COLUMN must set needs_rebuild = true immediately';
END $$;
SELECT lamina.reconcile_table('rew_dst');
DO $$ BEGIN
    ASSERT (SELECT array_agg((q->>'extra2')::int) FROM lamina.query('SELECT extra2 FROM rew_dst') q) = ARRAY[5, 5];
END $$;
ALTER TABLE public.rew_src DROP COLUMN extra2;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst');
END $$;
SELECT lamina.reconcile_table('rew_dst');
ALTER TABLE public.rew_src RENAME TO rew_src_renamed;
DO $$ BEGIN
    ASSERT (SELECT source_name FROM lamina.tables WHERE name = 'rew_dst') = 'public.rew_src_renamed',
        '15c RENAME TO must update lamina.tables.source_name';
END $$;
INSERT INTO public.rew_src_renamed VALUES (30, 'GAMMA');
SELECT lamina.reconcile_table('rew_dst');
DO $$ BEGIN
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM rew_dst') q) = '3';
END $$;

-- 15d. Non-superuser ALTER TABLE
CREATE ROLE lamina_nonsu_ddl LOGIN;
GRANT USAGE ON SCHEMA public TO lamina_nonsu_ddl;
CREATE TABLE public.nonsu_src (id int, val text);
INSERT INTO public.nonsu_src VALUES (1, 'hello');
SELECT lamina.convert_table('public.nonsu_src', 'nonsu_dst');
ALTER TABLE public.nonsu_src OWNER TO lamina_nonsu_ddl;
SET ROLE lamina_nonsu_ddl;
ALTER TABLE public.nonsu_src ALTER COLUMN val TYPE text USING upper(val);
RESET ROLE;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild AND s.dirty_since IS NOT NULL FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'nonsu_dst'),
        '15d non-superuser ALTER TABLE must set needs_rebuild = true';
END $$;
SELECT lamina.reconcile_table('nonsu_dst');
DO $$ BEGIN
    ASSERT (SELECT q->>'val' FROM lamina.query('SELECT val FROM nonsu_dst') q) = 'HELLO';
END $$;

-- 15e. ALTER TABLE under REPEATABLE READ
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT 1;
ALTER TABLE public.rew_src_renamed ALTER COLUMN val TYPE text USING lower(val);
COMMIT;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'rew_dst');
END $$;
SELECT lamina.reconcile_table('rew_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM rew_dst ORDER BY id') q
    ) = ARRAY['alpha', 'beta', 'gamma'];
END $$;

-- 15f. #1 + #10 combined: is_appended + schema-preserving & type-changing USING rewrites
CREATE TABLE public.comb_src (id int, val text);
INSERT INTO public.comb_src VALUES (1, 'one');
SELECT lamina.convert_table('public.comb_src', 'comb_dst');
CREATE TABLE public.comb_stg (id int, val text);
INSERT INTO public.comb_stg VALUES (2, '200');
SELECT lamina.append_table('public.comb_stg', 'comb_dst', 'drop');

ALTER TABLE public.comb_src ALTER COLUMN val TYPE text USING 'h_' || val;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'comb_dst');
END $$;
SELECT lamina.reconcile_table('comb_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::int || ':' || (q->>'val') ORDER BY (q->>'id')::int)
        FROM lamina.query('SELECT id, val FROM comb_dst ORDER BY id') q
    ) = ARRAY['1:h_one', '2:200'], '15f schema-preserving rewrite lost appended row';
END $$;

ALTER TABLE public.comb_src ALTER COLUMN id TYPE bigint USING id::bigint * 100;
DO $$ BEGIN
    ASSERT (SELECT s.needs_rebuild FROM lamina.sync_state s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'comb_dst');
END $$;
SELECT lamina.reconcile_table('comb_dst');
DO $$ BEGIN
    ASSERT (
        SELECT array_agg((q->>'id')::bigint || ':' || (q->>'val') ORDER BY (q->>'id')::bigint)
        FROM lamina.query('SELECT id, val FROM comb_dst ORDER BY id') q
    ) = ARRAY['2:200', '100:h_one'], '15f type-changing rewrite lost/corrupted appended row';
END $$;

-- 15g. RENAME COLUMN preserves sort_keys (with and without is_appended parts), DROP removes dropped sort key
CREATE TABLE public.sk_ren_plain (k1 int, k2 text, val int);
INSERT INTO public.sk_ren_plain VALUES (1, 'b', 10), (2, 'a', 20);
SELECT lamina.convert_table_sorted('public.sk_ren_plain', 'sk_ren_plain_dst', ARRAY['k1', 'k2']);
ALTER TABLE public.sk_ren_plain RENAME COLUMN k2 TO k2_ren;
SELECT lamina.reconcile_table('sk_ren_plain_dst');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'sk_ren_plain_dst') = ARRAY['k1', 'k2_ren'],
        '15g RENAME COLUMN on sorted plain table must preserve renamed sort key';
END $$;
ALTER TABLE public.sk_ren_plain DROP COLUMN k1;
SELECT lamina.reconcile_table('sk_ren_plain_dst');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'sk_ren_plain_dst') = ARRAY['k2_ren'],
        '15g DROP COLUMN on sorted plain table must drop only the dropped sort key';
    ASSERT (
        SELECT array_agg((q->>'k2_ren') || ':' || (q->>'val') ORDER BY (q->>'k2_ren'))
        FROM lamina.query('SELECT k2_ren, val FROM sk_ren_plain_dst ORDER BY k2_ren') q
    ) = ARRAY['a:20', 'b:10'], '15g query mismatch after sort key rename/drop';
END $$;

CREATE TABLE public.sk_ren_app (id int, k2 text, val text);
INSERT INTO public.sk_ren_app VALUES (2, 'b', 'h2'), (1, 'a', 'h1');
SELECT lamina.convert_table_sorted('public.sk_ren_app', 'sk_ren_app_dst', ARRAY['id', 'k2']);
CREATE TABLE public.sk_ren_stg (id int, k2 text, val text);
INSERT INTO public.sk_ren_stg VALUES (3, 'c', 'a3'), (4, 'd', 'a4');
SELECT lamina.append_table('public.sk_ren_stg', 'sk_ren_app_dst', 'drop');
ALTER TABLE public.sk_ren_app RENAME COLUMN id TO item_id;
ALTER TABLE public.sk_ren_app RENAME COLUMN k2 TO k2_ren;
SELECT lamina.reconcile_table('sk_ren_app_dst');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'sk_ren_app_dst') = ARRAY['item_id', 'k2_ren'],
        '15g RENAME COLUMN on sorted table with is_appended parts must preserve renamed sort_keys';
    ASSERT (
        SELECT array_agg((q->>'item_id')::int || ':' || (q->>'k2_ren') || ':' || (q->>'val') ORDER BY (q->>'item_id')::int)
        FROM lamina.query('SELECT item_id, k2_ren, val FROM sk_ren_app_dst ORDER BY item_id') q
    ) = ARRAY['1:a:h1', '2:b:h2', '3:c:a3', '4:d:a4'], '15g query mismatch on renamed sorted table with is_appended';
END $$;
ALTER TABLE public.sk_ren_app DROP COLUMN k2_ren;
SELECT lamina.reconcile_table('sk_ren_app_dst');
DO $$ BEGIN
    ASSERT (SELECT sort_keys FROM lamina.tables WHERE name = 'sk_ren_app_dst') = ARRAY['item_id'],
        '15g DROP COLUMN on sorted table with is_appended parts must drop k2_ren and keep item_id';
END $$;
ALTER TABLE public.sk_ren_app DROP COLUMN item_id;
SELECT lamina.reconcile_table('sk_ren_app_dst');
DO $$ BEGIN
    ASSERT (SELECT sort_keys IS NULL FROM lamina.tables WHERE name = 'sk_ren_app_dst'),
        '15g dropping all sort keys must set sort_keys = NULL';
    ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM sk_ren_app_dst') q) = '4',
        '15g row count mismatch after dropping sort keys';
END $$;

DELETE FROM lamina.tables WHERE name IN (
    'reuse_new', 'schema_evol', 'l_b1a', 'l_b1b', 'l_e3', 'l_sk', 'l_app_base',
    'iso_dst', 'gen_dst', 'self_app_dst', 'det_dst', 'app_evol_dst', 'app_cast_dst',
    'app_fail_dst', 'rew_dst', 'nonsu_dst', 'comb_dst', 'sk_ren_plain_dst', 'sk_ren_app_dst'
);
DROP TABLE public.orders_tmp_3, public.reuse_old, public.reuse_new, public.schema_evol_heap,
    public.h_b1a, public.h_b1b, public.h_e3, public.h_sk, public.h_app_base,
    public.iso_src, public.iso_stg, public.gen_src,
    public.self_app_src, public.app_evol_src, public.app_cast_src, public.app_fail_src,
    public.rew_src_renamed, public.nonsu_src, public.comb_src,
    public.sk_ren_plain, public.sk_ren_app;
REVOKE USAGE ON SCHEMA public FROM lamina_nonsu_ddl;
DROP ROLE lamina_nonsu_ddl;
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM lamina.tables) = 0,
        'final lamina.tables should be empty';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'public.orders_heap'::regclass AND tgname LIKE '_lamina_%'
    ), 'final cleanup trigger should drop source triggers';
    ASSERT NOT EXISTS (
        SELECT 1 FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'lamina' AND c.relname LIKE '_delta_%'
    ), 'final cleanup trigger should drop delta table';
END $$;
