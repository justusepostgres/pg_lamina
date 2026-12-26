CREATE EXTENSION pg_lamina;
CREATE TABLE src (id bigint, svc text, st int, f float8);
INSERT INTO src SELECT i, (ARRAY['api','ingest','query','worker',NULL])[1+i%5], CASE WHEN i%10=0 THEN 500 ELSE 200 END, i FROM generate_series(1,50000) i;
SELECT lamina.convert_table('src','t');
SELECT lamina.query(q) FROM unnest(ARRAY['SELECT sum(st), count(st) FROM t WHERE svc=''api''','SELECT sum(st), count(st) FROM t','SELECT svc, sum(st), count(st) FROM t GROUP BY svc ORDER BY 1 LIMIT 1','SELECT svc, sum(st) FROM t GROUP BY svc ORDER BY 1 LIMIT 1','SELECT svc, count(st), sum(st) FROM t GROUP BY svc ORDER BY 1 LIMIT 1','SELECT svc, count(st), avg(st) FROM t GROUP BY svc ORDER BY 1 LIMIT 1','SELECT svc, count(st), max(st), sum(st+1) FROM t GROUP BY svc ORDER BY 1 LIMIT 1','SELECT svc, count(svc), max(st), sum(st) FROM t GROUP BY svc ORDER BY 1 LIMIT 1']) q;
