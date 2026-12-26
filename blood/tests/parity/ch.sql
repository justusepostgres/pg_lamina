SELECT count(), uniqExact(kind), sum(num), avg(num) FROM events
SELECT kind, countIf(num > 0) AS a, sumIf(num, small = 1) AS b, avgIf(price, flag) AS c FROM events GROUP BY kind ORDER BY kind
SELECT any(small) IS NOT NULL AS a, argMax(url, id) AS b, argMin(kind, id) AS c, argMax(num, price * 100000 + id) AS d FROM events
SELECT quantileExact(0.9)(num) AS b, median(small) AS c, quantileExact(price) AS d FROM events
SELECT small, quantile(0.1)(num) AS q FROM events GROUP BY small ORDER BY small
SELECT toStartOfHour(at) AS h, count() AS c FROM events WHERE at IS NOT NULL GROUP BY h ORDER BY h LIMIT 10
SELECT toYYYYMM(day) AS m, count() AS c FROM events GROUP BY m ORDER BY m
SELECT toYear(at) AS y, toMonth(at) AS m, toDayOfWeek(at) AS d, count() AS c FROM events GROUP BY y, m, d ORDER BY y, m, d
SELECT domain(url) AS d, count() AS c FROM events GROUP BY d ORDER BY d
SELECT path(url) AS p, protocol(url) AS r, queryString(url) AS q FROM events WHERE id < 5 ORDER BY id
SELECT if(small > 0, 'p', 'n') AS s, count() AS c FROM events GROUP BY s ORDER BY s
SELECT multiIf(small < -10, 'low', small < 10, 'mid', 'high') AS s, count() AS c FROM events GROUP BY s ORDER BY s
SELECT kind, small, count() AS c FROM events GROUP BY kind, small ORDER BY kind, c DESC, small LIMIT 2 BY kind
SELECT kind, count() AS c FROM events GROUP BY kind WITH TOTALS ORDER BY kind
SELECT kind, flag, count() AS c FROM events GROUP BY kind, flag WITH ROLLUP ORDER BY kind, flag, c
SELECT small / 2 AS a, intDiv(small, 2) AS b, small % 3 AS c FROM events WHERE id < 10 ORDER BY id
SELECT 1 / 0 AS a, 9223372036854775807 + 1 AS b
SELECT positionCaseInsensitive(kind, 'A') AS p, count() AS c FROM events GROUP BY p ORDER BY p
SELECT length(kind) AS a, lengthUTF8(kind) AS b, count() AS c FROM events GROUP BY a, b ORDER BY a, b
SELECT extract(url, 'p/(\\d+)') AS a, match(url, 'shop') AS b FROM events WHERE id < 12 ORDER BY id
SELECT replaceRegexpAll(url, '[0-9]', '#') AS a, replaceRegexpOne(url, '[0-9]', '#') AS b FROM events WHERE id < 5 ORDER BY id
SELECT count() FROM events PREWHERE small = 3 WHERE num > 0
SELECT num * 2 AS dbl FROM events WHERE dbl > 99900 ORDER BY dbl, id
SELECT toInt64(price) AS a, toString(num) AS b, toFloat64('1.5') AS c FROM events WHERE id < 6 ORDER BY id
SELECT id, ratio FROM events ORDER BY ratio DESC, id LIMIT 10
SELECT id, num FROM events ORDER BY num, id LIMIT 5
SELECT num, id FROM events WHERE id < 30 ORDER BY num DESC, id
SELECT kind, uniqExact(small, flag) AS u FROM events GROUP BY kind ORDER BY kind
SELECT min(flag) AS a, max(flag) AS b, stddevPop(price) AS c, varSamp(price) AS d FROM events
SELECT sum(num) AS s, count(num) AS c, max(num) AS m, avg(num) AS a FROM events WHERE id < 0
SELECT DISTINCT flag, small > 0 AS p FROM events ORDER BY flag, p
SELECT dateDiff('day', day, toDate('2013-08-01')) AS d, count() AS c FROM events GROUP BY d ORDER BY d LIMIT 8
SELECT day + INTERVAL 1 MONTH AS d, addDays(day, 3) AS e FROM events WHERE id < 4 ORDER BY id
SELECT kind, anyLast(small) IS NULL AS a FROM events GROUP BY kind ORDER BY kind
SELECT countIf(kind = 'alpha') / count() AS share FROM events
SELECT concat(kind, '/', toString(small)) AS k FROM events WHERE id < 9 ORDER BY id
SELECT formatDateTime(at, '%Y-%m') AS m, count() AS c FROM events GROUP BY m ORDER BY m
SELECT e.id, i.label FROM events AS e INNER JOIN items AS i ON e.num = i.item_id ORDER BY e.id, i.label LIMIT 10
SELECT kind, small, count() AS c, sum(num) AS s FROM events WHERE small > 17 GROUP BY kind, small WITH TOTALS HAVING c > 85 ORDER BY kind, small LIMIT 3
SELECT kind, small, count() AS c, grouping(kind, small) AS g FROM events WHERE small > 18 GROUP BY kind, small WITH ROLLUP WITH TOTALS ORDER BY kind, small, g
SELECT id, sum(num) OVER (PARTITION BY kind ORDER BY id) AS s, lag(num, 1, 7) OVER (ORDER BY id) AS l FROM events WHERE id < 60 ORDER BY id
SELECT small, count() AS c FROM events GROUP BY ALL WITH ROLLUP ORDER BY small, c
SELECT count() FROM events e LEFT JOIN items i ON e.num = i.item_id WHERE i.weight > 3
SELECT * FROM (SELECT small, item_id FROM items WHERE item_id < -280) a INNER JOIN (SELECT small, weight FROM items WHERE item_id < -280) b USING (small) ORDER BY small, item_id, weight
