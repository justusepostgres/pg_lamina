-- The largest groups by a count, when almost every key is unique. Groups of one row are alike only if the count leaves
-- no row out.
SET client_min_messages = error; CREATE EXTENSION pg_lamina;
CREATE TABLE h (k bigint NOT NULL, v int, n int NOT NULL);
INSERT INTO h SELECT (hashint8extended(g, 7) >> 24) * 1000 + g % 1000, CASE WHEN g % 1000 = 0 THEN 1 END, g % 3 FROM generate_series(1, 300000) g;
INSERT INTO h SELECT 5, NULL, 1 FROM generate_series(1, 3);
SELECT lamina.convert_table('h', 'l');
\pset format unaligned
\pset tuples_only on
SELECT lamina.query('SELECT k, count(*) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 1');
CREATE FUNCTION counts(q text) RETURNS text LANGUAGE sql AS $$ SELECT string_agg(r->>'c', ' ') FROM lamina.query(q) r $$;
SELECT counts('SELECT k, count(*) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(n) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(DISTINCT n) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(v) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(DISTINCT v) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(DISTINCT nullif(n, 1)) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(v) AS c FROM l GROUP BY k HAVING count(v) >= 1 ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(*) FILTER (WHERE n = 2 AND v = 1) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, count(DISTINCT n) FILTER (WHERE v = 1) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SET lamina.sql_dialect = clickhouse;
SELECT counts('SELECT k, countIf(v = 1) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
SELECT counts('SELECT k, uniqExact(v) AS c FROM l GROUP BY k ORDER BY c DESC LIMIT 5');
