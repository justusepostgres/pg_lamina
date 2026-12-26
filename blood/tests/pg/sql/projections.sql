\pset format unaligned
CREATE EXTENSION pg_lamina;
SELECT setseed(0.5);
CREATE TABLE src (id bigint, day date, at timestamp, svc text, code char(6), st int, ms float8, note varchar(20));
INSERT INTO src SELECT i, DATE '2024-01-01' + ((i-1)%120)::int, timestamp '2024-01-01' + i * interval '37 s', (ARRAY['api','ingest','query','worker',NULL])[1+i%5], 'c'||(i%3), CASE WHEN i%10=0 THEN 500 ELSE 200 END, CASE WHEN i%7=0 THEN NULL ELSE (i%100)*1.5 END, 'n'||(i%1000) FROM generate_series(1,50000) i;
SELECT lamina.convert_table_sorted('src','t',ARRAY['id']);
\echo == create
SELECT lamina.create_projection('t','roll','SELECT svc, date_trunc(''month'', at) AS mon, code, count(*) AS n, count(ms) AS c, sum(ms) AS s, min(ms), max(ms) AS mx, avg(st) FROM t GROUP BY svc, mon, code');
SELECT lamina.create_projection('t','small','SELECT svc, count(*), sum(st) AS st, avg(ms) FROM t WHERE st = 500 GROUP BY svc');
SELECT lamina.create_projection('t','bysvc','SELECT id, svc, day, ms FROM t', ARRAY['svc','day']);
SELECT lamina.create_projection('t','errs','SELECT id, note, st, code FROM t WHERE st >= 500 ORDER BY note');
SELECT * FROM lamina.list_projections('t');
SELECT kind, name, proj_schema, dialect FROM lamina.projections ORDER BY id;
SELECT count(*), sum(row_count) FROM lamina.projection_parts GROUP BY projection_id ORDER BY projection_id;
CREATE FUNCTION q(t text) RETURNS void LANGUAGE plpgsql AS $f$
DECLARE r jsonb; p text; b text; d text;
BEGIN
  FOREACH d IN ARRAY ARRAY['clickhouse','postgres'] LOOP
    PERFORM set_config('lamina.sql_dialect', d, false);
    BEGIN
    p := lamina.profile_query(t)::jsonb->>'projection_used';
    SELECT string_agg(x::text, ' ') INTO b FROM lamina.query(t) x;
    RAISE NOTICE '% [%] % => %', t, d, coalesce(p,'-'), left(b, 600);
    EXCEPTION WHEN OTHERS THEN RAISE NOTICE '% [%] error %', t, d, sqlerrm; END;
  END LOOP;
END $f$;
\set VERBOSITY terse
CREATE TABLE qs(n serial, t text);
INSERT INTO qs(t) VALUES
('SELECT svc, count(*) FROM t GROUP BY svc ORDER BY svc NULLS LAST'),
('SELECT svc, count(*) AS cnt, sum(ms), avg(ms) FROM t GROUP BY svc ORDER BY cnt DESC, svc NULLS LAST LIMIT 3'),
('SELECT date_trunc(''month'', at) AS m, max(ms), min(ms), min(svc) FROM t WHERE svc IN (''api'',''query'') GROUP BY m ORDER BY m'),
('SELECT x.code, sum(x.ms) / count(x.ms) AS r FROM t x GROUP BY 1 HAVING count(*) > 10 ORDER BY sum(ms) DESC, 1'),
('SELECT svc, count(*) FROM t WHERE st = 500 GROUP BY svc ORDER BY svc'),
('SELECT svc, sum(st), avg(ms) FROM t WHERE 500 = st AND svc > ''b'' GROUP BY svc ORDER BY svc'),
('SELECT avg(st) FROM t WHERE svc = ''api'''),
('SELECT avg(ms), sum(ms), count(*) FROM t WHERE svc = ''nope'''),
('SELECT count(*) FROM t'),
('SELECT svc FROM t WHERE svc = ''api'' ORDER BY svc LIMIT 2'),
('SELECT svc, code, count(*) c FROM t GROUP BY ROLLUP(svc, code) ORDER BY 1 NULLS LAST, 2 NULLS LAST'),
('SELECT svc, code, grouping(svc) g, count(*) c FROM t GROUP BY GROUPING SETS ((svc),(code)) ORDER BY 1 NULLS LAST, 2 NULLS LAST'),
('SELECT svc, count(*) c FROM t GROUP BY svc WITH TOTALS ORDER BY svc'),
('SELECT upper(svc) u, count(*) FROM t GROUP BY u ORDER BY u'),
('SELECT upper(svc) u, count(*) k, k * 2 FROM t GROUP BY u ORDER BY k*2, u'),
('SELECT svc, count(DISTINCT id) FROM t GROUP BY svc ORDER BY svc'),
('SELECT svc, sum(ms) FILTER (WHERE st = 500) FROM t GROUP BY svc ORDER BY svc'),
('SELECT id, ms FROM t WHERE svc = ''api'' AND day >= DATE ''2024-04-20'' ORDER BY id LIMIT 5'),
('SELECT count(*), sum(id) FROM t WHERE svc = ''api'' AND day BETWEEN DATE ''2024-02-01'' AND DATE ''2024-02-03'''),
('SELECT count(*), sum(id) FROM t WHERE svc LIKE ''wor%'''),
('SELECT id FROM t WHERE id = 77'),
('SELECT * FROM t WHERE svc = ''api'' AND id < 12 ORDER BY id'),
('SELECT note, count(*) FROM t WHERE st >= 500 GROUP BY note ORDER BY 2 DESC, 1 LIMIT 3'),
('SELECT note, ms FROM t WHERE st >= 500 ORDER BY id LIMIT 3'),
('SELECT code, count(*) FROM t WHERE code = ''c1'' GROUP BY code'),
('SELECT code, count(*) FROM t WHERE code = ''c1  '' AND st >= 500 GROUP BY code'),
('SELECT a.svc, count(*) FROM t a JOIN t b ON a.id = b.id GROUP BY a.svc ORDER BY a.svc'),
('WITH z AS (SELECT 1) SELECT svc, count(*) FROM t GROUP BY svc ORDER BY svc'),
('SELECT svc, count(*) FROM (SELECT * FROM t) s GROUP BY svc ORDER BY svc');
SELECT q(t) FROM qs ORDER BY n;
SET lamina.sql_dialect='postgres';
SELECT lamina.explain('SELECT svc, count(*) FROM t GROUP BY svc');
\echo == appended rows
INSERT INTO src VALUES (50001,'2024-07-01','2024-07-01','new','c9',500,7,'x'),(50002,'2024-07-01','2024-01-05','api','c1',200,1000,'y');
SELECT lamina.reconcile_table('t');
CREATE TABLE more (LIKE src);
INSERT INTO more SELECT id+100000, day, at, svc, code, st, ms, note FROM src WHERE id <= 1000;
SELECT lamina.append_table('more','t','keep');
SELECT * FROM lamina.list_projections('t');
SELECT q(t) FROM qs WHERE n IN (1,2,5,6,18,19,23) ORDER BY n;
UPDATE src SET ms = 1 WHERE id = 50002;
SELECT name, row_count, status FROM lamina.list_projections('t');
SELECT q(t) FROM qs WHERE n IN (1,2) ORDER BY n;
SELECT lamina.reconcile_table('t');
SELECT name, row_count, status FROM lamina.list_projections('t');
SELECT q(t) FROM qs WHERE n IN (1,2,5,6,18,19,23) ORDER BY n;
SELECT lamina.set_partition_by('t','date_trunc(''month'', day)');
SELECT q(t) FROM qs WHERE n IN (1,18) ORDER BY n;
SELECT lamina.drop_partition('t','2024-02-01');
SELECT name, row_count, status FROM lamina.list_projections('t');
SELECT q(t) FROM qs WHERE n IN (1,19) ORDER BY n;
SELECT lamina.refresh_projection('t','roll');
\echo == errors
SELECT lamina.create_projection('t','roll','SELECT svc, count(*) FROM t GROUP BY svc');
SELECT lamina.create_projection('t','Bad','SELECT svc, count(*) FROM t GROUP BY svc');
SELECT lamina.create_projection('t','x','SELECT svc, count(*) FROM u GROUP BY svc');
SELECT lamina.create_projection('t','x','SELECT svc, count(*) FROM t');
SELECT lamina.create_projection('t','x','SELECT svc, stddev(ms) FROM t GROUP BY svc');
SELECT lamina.create_projection('t','x','SELECT svc, count(*) FROM t GROUP BY svc LIMIT 3');
SELECT lamina.create_projection('t','x','SELECT svc, count(*) FROM t GROUP BY svc', ARRAY['zz']);
SELECT lamina.create_projection('t','x','SELECT svc FROM t', ARRAY['id']);
SELECT lamina.create_projection('t','x','SELECT svc, nope FROM t');
SELECT lamina.create_projection('t','x','SELECT svc FROM t WHERE ms = ''abc''');
SELECT lamina.create_projection('nope','x','SELECT svc FROM t');
SELECT lamina.drop_projection('t','zz');
SELECT lamina.refresh_projection('t','zz');
\echo == rollback, renames
BEGIN; SELECT lamina.create_projection('t','tmp','SELECT day, count(*) FROM t GROUP BY day');
SELECT lamina.drop_projection('t','roll'); SELECT name FROM lamina.list_projections('t'); ROLLBACK;
SELECT q(t) FROM qs WHERE n IN (1) ORDER BY n;
SELECT lamina.drop_projection('t','small');
ALTER TABLE src RENAME COLUMN note TO remark;
SELECT lamina.reconcile_table('t');
SELECT name, row_count, status FROM lamina.list_projections('t');
SELECT count(*) FROM pg_ls_dir('pg_lamina/'||(SELECT oid FROM pg_database WHERE datname=current_database())||'/1/_projections');
DELETE FROM lamina.tables;
SELECT count(*) FROM lamina.projections;
SELECT count(*) FROM pg_ls_dir('pg_lamina') x WHERE x = (SELECT oid::text FROM pg_database WHERE datname=current_database());
