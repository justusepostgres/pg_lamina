SELECT count(*), count(flag), count(num), count(ratio), count(note), count(code) FROM events
SELECT sum(id), sum(small), sum(num), min(big), max(big), min(num), max(num) FROM events
SELECT avg(num) AS a, avg(price) AS b, sum(price) AS c, min(price) AS d, max(price) AS e FROM events
SELECT min(url), max(url), min(note), max(note), min(kind), max(kind) FROM events
SELECT min(day), max(day), min(at), max(at) FROM events
SELECT min(ratio) AS a, max(ratio) AS b FROM events
SELECT flag, count(*) AS c FROM events GROUP BY flag ORDER BY flag
SELECT flag, count(*) AS c FROM events GROUP BY flag ORDER BY flag DESC
SELECT flag, count(*) AS c FROM events GROUP BY flag ORDER BY flag NULLS FIRST
SELECT kind, count(*) AS c, count(DISTINCT small) AS d, sum(num) AS s FROM events GROUP BY kind ORDER BY kind
SELECT kind, small, count(*) AS c FROM events GROUP BY kind, small ORDER BY kind, small LIMIT 40
SELECT small, kind, max(url) AS u, min(note) AS n FROM events GROUP BY small, kind ORDER BY small DESC, kind DESC LIMIT 30 OFFSET 15
SELECT ratio, count(*) AS c FROM events GROUP BY ratio HAVING count(*) > 2 ORDER BY ratio LIMIT 50
SELECT note, count(*) AS c FROM events GROUP BY note ORDER BY c DESC, note LIMIT 5
SELECT url FROM events WHERE id = 12345
SELECT id, url FROM events WHERE url LIKE '%shop%/p/1234_%' ORDER BY id
SELECT count(*) FROM events WHERE kind LIKE 'a%'
SELECT count(*) FROM events WHERE kind ILIKE 'A%'
SELECT count(*) FROM events WHERE kind NOT LIKE '%a%'
SELECT count(*) FROM events WHERE note LIKE '%xxx'
SELECT count(*) FROM events WHERE kind = '' OR kind IS NULL
SELECT count(*) FROM events WHERE kind <> 'alpha'
SELECT count(*) FROM events WHERE kind > 'alpha' AND kind <= 'gamma ray'
SELECT count(*) FROM events WHERE kind IN ('alpha', 'Beta', 'nothing')
SELECT count(*) FROM events WHERE kind NOT IN ('alpha', 'Beta')
SELECT count(*) FROM events WHERE num IN (1, 2, 3, 100, -5)
SELECT count(*) FROM events WHERE num NOT IN (1, NULL)
SELECT count(*) FROM events WHERE num BETWEEN -100 AND 100
SELECT count(*) FROM events WHERE num NOT BETWEEN -40000 AND 40000
SELECT count(*) FROM events WHERE flag
SELECT count(*) FROM events WHERE NOT flag
SELECT count(*) FROM events WHERE flag IS NOT TRUE
SELECT count(*) FROM events WHERE flag IS FALSE AND num > 0
SELECT count(*) FROM events WHERE ratio > 1000.5
SELECT count(*) FROM events WHERE ratio = 'NaN'
SELECT count(*) FROM events WHERE price = 12.5 OR price < 1
SELECT count(*) FROM events WHERE day = '2013-05-01'
SELECT count(*) FROM events WHERE day >= date '2013-05-01' AND day < date '2013-05-01' + interval '1 month'
SELECT count(*) FROM events WHERE at >= '2013-04-10 12:00:00' AND at < timestamp '2013-04-11 00:00:00'
SELECT date_trunc('day', at) AS d, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT extract(hour FROM at) AS h, count(*) AS c FROM events GROUP BY h ORDER BY h
SELECT extract(dow FROM day) AS h, extract(month FROM day) AS m, count(*) AS c FROM events GROUP BY 1, 2 ORDER BY 1, 2
SELECT day, count(*) AS c, sum(price) AS s FROM events GROUP BY day HAVING count(*) > 100 ORDER BY s DESC, day LIMIT 10
SELECT id, num, num + 1 AS a, num * 2 AS b, num / 7 AS c, num % 7 AS d, -num AS e FROM events WHERE id < 20 ORDER BY id
SELECT id, price / 3 AS a, price * small AS b, small / 2.0 AS c FROM events WHERE id BETWEEN 100 AND 120 ORDER BY id
SELECT id, CASE WHEN small < 0 THEN 'neg' WHEN small = 0 THEN 'zero' ELSE 'pos' END AS s FROM events WHERE id < 30 ORDER BY id
SELECT CASE kind WHEN 'alpha' THEN 1 WHEN 'Beta' THEN 2 END AS k, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT CASE WHEN small > 0 THEN kind ELSE '' END AS k, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT coalesce(kind, 'missing') AS k, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT upper(kind) AS u, lower(kind) AS l, length(kind) AS n, octet_length(kind) AS o, count(*) AS c FROM events GROUP BY 1, 2, 3, 4 ORDER BY 1, 2
SELECT substring(url, 1, 12) AS s, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT regexp_replace(url, '^https?://([^/]+)/.*$', '\1') AS h, count(*) AS c, avg(length(url)) AS l FROM events GROUP BY 1 ORDER BY 1
SELECT count(*) FROM events WHERE url ~ 'shop.*q=[a-f]'
SELECT kind || '-' || small AS k, count(*) AS c FROM events WHERE small BETWEEN 0 AND 1 GROUP BY 1 ORDER BY 1
SELECT DISTINCT kind FROM events ORDER BY kind
SELECT DISTINCT kind, flag FROM events ORDER BY 1, 2
SELECT count(DISTINCT kind) AS a, count(DISTINCT url) AS b, count(DISTINCT num) AS c, count(DISTINCT ratio) AS d, count(DISTINCT note) AS e FROM events
SELECT flag, count(DISTINCT note) AS a, count(DISTINCT day) AS b FROM events GROUP BY flag ORDER BY flag
SELECT count(*) FILTER (WHERE num > 0) AS a, sum(num) FILTER (WHERE small = 1) AS b, avg(price) FILTER (WHERE kind = 'alpha') AS c FROM events
SELECT stddev(price) AS a, stddev_pop(price) AS b, variance(num) AS c, var_pop(num) AS d FROM events
SELECT kind, stddev(price) AS a, var_samp(small) AS b FROM events GROUP BY kind ORDER BY kind
SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY num) AS a, percentile_disc(0.9) WITHIN GROUP (ORDER BY price) AS b FROM events
SELECT small, percentile_cont(0.25) WITHIN GROUP (ORDER BY price DESC) AS a FROM events GROUP BY small ORDER BY small
SELECT bool_and(flag) AS a, bool_or(flag) AS b, every(num > -100000) AS c FROM events
SELECT kind, bool_or(num > 49990) AS b FROM events GROUP BY kind ORDER BY kind
SELECT sum(num), count(*), min(kind), avg(price) FROM events WHERE id < 0
SELECT kind, sum(num) FROM events WHERE id < 0 GROUP BY kind
SELECT id, note FROM events ORDER BY note DESC, id LIMIT 7
SELECT id, note FROM events ORDER BY note, id LIMIT 7
SELECT id, ratio FROM events ORDER BY ratio DESC, id LIMIT 300
SELECT id, ratio FROM events ORDER BY ratio, id LIMIT 5
SELECT id, kind, url FROM events ORDER BY kind, url LIMIT 12
SELECT id, at FROM events ORDER BY at DESC NULLS LAST, id LIMIT 5 OFFSET 3
SELECT * FROM events WHERE id IN (5, 30005, 40005) ORDER BY id
SELECT id FROM events WHERE num > (SELECT avg(num) FROM events) + 49000 ORDER BY id LIMIT 20
SELECT count(*) FROM events WHERE num IN (SELECT item_id FROM items)
SELECT count(*) FROM events WHERE kind IN (SELECT label FROM items WHERE label IS NOT NULL)
SELECT count(*) FROM events WHERE kind NOT IN (SELECT label FROM items)
WITH a AS (SELECT kind, count(*) AS c FROM events GROUP BY kind), b AS (SELECT max(c) AS m FROM a) SELECT kind, c FROM a WHERE c > (SELECT m FROM b) - 200 ORDER BY kind
SELECT k, sum(c) AS s FROM (SELECT kind AS k, small, count(*) AS c FROM events GROUP BY kind, small) x WHERE c > 60 GROUP BY k ORDER BY k
SELECT kind AS v FROM events WHERE id < 5 UNION ALL SELECT label FROM items WHERE item_id < -290 ORDER BY v
SELECT kind FROM events UNION SELECT label FROM items ORDER BY 1
SELECT 1 + 1 AS a, 'x' AS b, NULL AS c, 7 / 2 AS d, 7 % 3 AS e, 2.5 * 2 AS f, true AS g
SELECT 9223372036854775807 + 1
SELECT 1 / 0
SELECT sum(big) FROM events
SELECT cast('12' AS int) + 1 AS a, '3.5'::float8 AS b, 'abc'::varchar(2) AS c, 12.7::int AS d, true::int AS e
SELECT date '2013-01-31' + interval '1 month' AS a, timestamp '2013-01-31 10:00:00' - interval '90 minutes' AS b, date '2013-03-01' - 1 AS c
SELECT round(price) AS a, floor(price) AS b, ceil(price) AS c, abs(small) AS d, sqrt(price) AS e FROM events WHERE id < 8 ORDER BY id
SELECT id, greatest(num, small) AS a, least(num, small) AS b, nullif(small, 3) AS c FROM events WHERE id < 25 ORDER BY id
SELECT count(*) FROM events WHERE kind IS DISTINCT FROM 'alpha'
SELECT small AS s, count(*) FROM events GROUP BY s ORDER BY count(*) DESC, s LIMIT 5
SELECT small % 3 AS m, sum(small) + count(*) AS x, max(num) - min(num) AS r FROM events GROUP BY small % 3 ORDER BY m
SELECT count(*) FROM events WHERE code = 'ab'
SELECT code, count(*) AS c FROM events GROUP BY code ORDER BY code
SELECT count(*) FROM events WHERE code < 'b' AND code <> 'abc'
SELECT length(code) AS l, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT to_char(at, 'YYYY-MM-DD HH24:MI') AS t, count(*) AS c FROM events WHERE id < 30 GROUP BY 1 ORDER BY 1
SELECT bogus FROM events
SELECT kind, num FROM events GROUP BY kind
SELECT e.id, i.label FROM events e JOIN items i ON e.num = i.item_id ORDER BY e.id, i.label LIMIT 20
SELECT i.item_id, i.label, count(e.id) AS c FROM items i LEFT JOIN events e ON e.num = i.item_id GROUP BY i.item_id, i.label ORDER BY c DESC, i.item_id LIMIT 20
SELECT count(*) FROM events e, items i WHERE e.num = i.item_id AND i.weight > 5
SELECT e.small, i.item_id FROM events e RIGHT JOIN items i ON e.num = i.item_id AND e.flag ORDER BY 2, 1 LIMIT 30
SELECT count(*), count(e.id), count(i.item_id) FROM events e FULL JOIN items i ON e.num = i.item_id
SELECT small, count(*) AS c, sum(i.weight) AS w FROM events JOIN items i USING (small) GROUP BY small ORDER BY small
SELECT a.item_id, b.item_id AS other FROM items a CROSS JOIN items b WHERE a.item_id < -294 AND b.item_id > 1190 ORDER BY 1, 2
SELECT a.item_id, b.item_id AS o FROM items a JOIN items b ON a.item_id < b.item_id AND a.small = b.small WHERE a.item_id < -200 ORDER BY 1, 2 LIMIT 20
SELECT id, small, row_number() OVER (PARTITION BY small ORDER BY id) AS r FROM events WHERE id < 200 ORDER BY id
SELECT id, rank() OVER (ORDER BY small) AS r, dense_rank() OVER (ORDER BY small) AS d FROM events WHERE id < 60 ORDER BY id
SELECT id, sum(num) OVER (ORDER BY id) AS s, avg(num) OVER (PARTITION BY kind) AS a, count(*) OVER () AS c FROM events WHERE id < 60 ORDER BY id
SELECT id, lag(num) OVER (ORDER BY id) AS a, lead(num, 2, 0) OVER (ORDER BY id) AS b, first_value(num) OVER (PARTITION BY small ORDER BY id) AS f, last_value(num) OVER (PARTITION BY small ORDER BY id) AS l FROM events WHERE id < 80 ORDER BY id
SELECT id, sum(num) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS s, max(num) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS m FROM events WHERE id < 40 ORDER BY id
SELECT kind, count(*) AS c, rank() OVER (ORDER BY count(*) DESC) AS r FROM events GROUP BY kind ORDER BY r, kind
SELECT id, ntile(4) OVER (ORDER BY id) AS n, percent_rank() OVER (ORDER BY small) AS p, cume_dist() OVER (ORDER BY small) AS c FROM events WHERE id < 30 ORDER BY id
SELECT kind, small, count(*) AS c, grouping(kind, small) AS g FROM events WHERE small > 17 GROUP BY ROLLUP(kind, small) ORDER BY kind, small, g
SELECT sum(big) AS s, avg(big) AS a FROM events WHERE id < 5
SELECT kind, small, count(*) AS c, sum(price) AS p FROM events GROUP BY kind, ROLLUP(small) HAVING count(*) > 400 ORDER BY kind, small NULLS FIRST, c
SELECT small, count(*) AS c FROM events WHERE id < 0 GROUP BY ROLLUP(small)
SELECT flag, count(DISTINCT kind) AS k, grouping(flag) AS g FROM events GROUP BY ROLLUP(flag) ORDER BY g, flag
SELECT id, sum(price) OVER (PARTITION BY kind ORDER BY id RANGE BETWEEN 100 PRECEDING AND 50 FOLLOWING) AS s FROM events WHERE id < 400 ORDER BY id
SELECT id, count(*) OVER (ORDER BY day RANGE BETWEEN INTERVAL '3 days' PRECEDING AND CURRENT ROW) AS c FROM events WHERE id < 200 ORDER BY id
SELECT id, count(*) OVER (ORDER BY at DESC RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND INTERVAL '1 minute' FOLLOWING) AS c FROM events WHERE id < 200 ORDER BY id
SELECT id, min(price) OVER w AS lo, max(kind) OVER w AS hi, row_number() OVER w AS r FROM events WHERE id < 150 WINDOW w AS (PARTITION BY flag ORDER BY num, id) ORDER BY id
SELECT id, count(price) FILTER (WHERE small > 0) OVER (PARTITION BY flag) AS c, bool_and(flag) OVER (ORDER BY id) AS b FROM events WHERE id < 100 ORDER BY id
SELECT id, lag(kind, 1, 'none') OVER (PARTITION BY flag ORDER BY id) AS l FROM events WHERE id < 100 ORDER BY id
SELECT s.small, s.c, s.r FROM (SELECT small, count(*) AS c, rank() OVER (ORDER BY count(*) DESC, small) AS r FROM events GROUP BY small) s WHERE s.r <= 5 ORDER BY s.r
SELECT e.id, i.label, j.weight AS w2 FROM events e LEFT JOIN items i ON e.num = i.item_id AND i.weight > 5 LEFT JOIN items j ON j.item_id = i.item_id WHERE e.id < 3000 AND e.num < 1200 AND e.num > -300 ORDER BY e.id, i.label, w2
SELECT count(*) FROM events e LEFT JOIN items i ON e.num = i.item_id WHERE i.item_id IS NULL
SELECT count(*) FROM events a JOIN events b ON a.kind = b.kind AND a.small = b.small WHERE a.id < 500 AND b.id < 500
SELECT i.label, count(*) AS c FROM events e JOIN items i ON e.kind = i.label GROUP BY i.label ORDER BY i.label
SELECT i.label, max(e.price) AS m, count(DISTINCT e.small) AS d FROM events e INNER JOIN items i ON e.num = i.item_id WHERE e.id < 90000 GROUP BY 1 ORDER BY 1
SELECT e.small, x.c FROM events e JOIN (SELECT small, count(*) AS c FROM items GROUP BY small) x ON x.small = e.small WHERE e.id < 30 ORDER BY e.id
SELECT code, count(*) AS c FROM events GROUP BY code ORDER BY code
SELECT count(*) FROM events WHERE code IN ('ab', 'abc  ', 'zz')
SELECT count(*) FROM events WHERE code LIKE 'ab%'
SELECT count(*) FROM events WHERE code LIKE 'ab'
SELECT code || '|' AS x, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
SELECT upper(code) AS u, max(code) AS m, min(code) AS n FROM events GROUP BY 1 ORDER BY 1
SELECT count(*) FROM events WHERE code BETWEEN 'ab' AND 'b'
SELECT to_char(at, 'Mon DD, YYYY HH12:MI:SS AM') AS a, to_char(day, 'FMMonth FMDD Day IYYY-IW Q DDD') AS b FROM events WHERE id < 20 ORDER BY id
SELECT to_char(day, 'YYYY') AS y, count(*) AS c FROM events GROUP BY 1 ORDER BY 1
