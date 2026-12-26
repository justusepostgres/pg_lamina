SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE t NOT LIKE '%longer value%' AND path NOT LIKE '%nowhere%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (small = -19 OR i64 = -747897726269901902)
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE path IN ('https://example.com/7/page/37', 'https://example.com/3/page/2513?q=12395827033722513') AND f64 = 7213
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT ((b = false OR path IN ('https://example.com/5/page/1')))
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (ts_us = '1969-12-20' AND path BETWEEN 'https://example.com/3/page/2513' AND 'https://example.com/7/page/37' OR i64 > -2618462389527555468)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE t > 'alpha'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (d = '1954-11-10' OR t NOT LIKE 'alpha%')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE b = false
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE b IS TRUE
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (ts_us >= '1969-12-20' OR f64 <> -577.25)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (id NOT IN (412, 922, 149, 114) OR d NOT BETWEEN '2003-10-21' AND '1954-11-10') AND small NOT IN (23)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (b IS TRUE OR path NOT LIKE '%nowhere%')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE i64 > 440427938258548116 AND ts_us = '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE path > 'http' AND b IS NOT NULL
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d IS NULL AND small BETWEEN -13 AND 21
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (path = 'https://example.com/3/page/2513' AND small IN (2, -5, -3, 15) OR f64 > 0)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d > '2060-01-01' AND b = false
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE ts_us IN ('2380-01-01', '2049-12-03 00:21:27') AND small > 9 AND path >= 'https://example.com/3/page/2513?q=12395827033722513'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE path NOT IN ('http', 'https://example.com/5/page/1', 'https://example.com/3/page/2513?q=12395827033722513') AND small NOT IN (3, -26) AND small = 23
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE small <= 27 AND d <> '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d > '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (small <= 8 OR t LIKE 'żó%') AND path LIKE 'https://example.com/9%'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT ((ts_us NOT IN ('2049-12-03 00:21:27', '2049-12-03 00:21:27', '1969-12-20') OR t ILIKE '%'))
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (t BETWEEN 'x' AND 'alphabet' OR ts_us IS NULL)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE i64 = -3371549550006037014 AND small NOT IN (-10)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d <> '2054-11-15' AND t NOT LIKE '%longer value%'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (f64 <= -577.25 AND path NOT LIKE '%/page/4999?q=1%')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE small = 5
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE t NOT LIKE '%' AND path NOT LIKE 'https://example.com/9%' AND NOT b
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (b = false AND id NOT BETWEEN 983 AND 871)
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE path = 'https://example.com/7/page/37' AND path NOT LIKE 'https://example.com/3/page/25%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d = '1945-05-12' AND path ILIKE '%/3/page/2513?q=12395827033722513'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE small > -7 AND small NOT BETWEEN 27 AND -18
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (path = '' OR t NOT BETWEEN '日本語テキスト' AND 'alpha') AND d <> '1954-11-10'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (d = '2054-11-15' OR ts_us = '2380-01-01') AND t LIKE 'alpha%'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT ((small >= 1 OR t ILIKE '%') AND f64 IN (0, 0, -577.25))
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE f64 NOT IN (100000, 0)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE f64 IN (24000.5, 0, 7213) AND id = 481 AND NOT b
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE t > 'alphabet' AND t NOT LIKE 'al_ha%'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d >= '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (t NOT IN ('', 'żółw', 'zz') OR small = -19)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE ts_us < '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE t = 'alpha' AND b
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE path = 'zzz' AND f64 IN (24000.5, 100000) AND path < 'http'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE d NOT IN ('2003-10-21', '2003-10-21') AND small NOT BETWEEN -5 AND -18
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small <= -15
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE b = false AND t IN ('', 'x', '', 'a much longer val') AND ts_us NOT IN ('2380-01-01', '2380-01-01', '2380-01-01', '2380-01-01')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (small > 12 OR t = '日本語テキスト')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t ILIKE 'alpha%'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (ts_us = '2380-01-01' OR b IS NULL)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (small = -14 OR b)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d NOT IN ('1954-11-10', '2054-11-15', '2054-11-15', '2060-01-01') AND d <= '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (path = 'https://example.com/3/page/2513?q=12395827033722513' AND path NOT BETWEEN 'https://example.com/3/page/2513' AND 'https://example.com/0/page/0' OR b)
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (small = -20 AND path = '' OR NOT b)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE small > -4 AND small <> -3
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (i64 > 4439891703469135908 OR d <> '2003-10-21')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (i64 BETWEEN -2584570591656816913 AND 2916473942774688651 AND t IN ('alphabet', 'a much longer value that repeats now and then') OR t = 'zz')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small = -27 AND path = 'https://example.com/0/page/0'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d <> '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t IN ('alphabet', 'zz') AND small >= 22
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (t LIKE 'al_ha%' AND t LIKE '%longer value%' OR small = 15)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t ILIKE 'alpha%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d IN ('2060-01-01', '1945-05-12', '1945-05-12') AND small = 21
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE path = 'https://example.com/3/page/2513?q=12395827033722513' AND path ILIKE '%/page/4999?q=1%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (d < '2054-11-15' OR b)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d = '1945-05-12' AND id NOT IN (385, 308, 866, 169)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us <= '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (d IN ('1945-05-12', '1945-05-12', '1945-05-12', '1945-05-12') OR d > '2003-10-21')
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE path NOT BETWEEN 'https://example.com/9/page/4999' AND 'https://example.com/7/page/37'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE path NOT LIKE 'https://example.com/3/page/25%' AND small BETWEEN -26 AND 10
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE b IS NULL AND small = 14
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small > 6 AND i64 IN (246439781477820456, -825550929945602199)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t = 'unique-5' AND path LIKE 'http%_5?q=%' AND t IN ('alpha', 'alphabet')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE path ILIKE 'https://example.com/9%' AND t BETWEEN 'x' AND 'żółw'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE ts_us > '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t <= 'x' AND t <= 'żółw' AND b = false
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t LIKE 'alpha%' AND small = -22
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small NOT IN (-14) AND path = 'https://example.com/7/page/37' AND d = '2054-11-15'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE d NOT IN ('1954-11-10') AND i64 BETWEEN -2151185913099077280 AND -1518119433092037275
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE ((b = false OR d BETWEEN '2060-01-01' AND '2060-01-01') OR small <> 13)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE d >= '2003-10-21' AND path < 'https://example.com/0/page/0'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE b = false AND b IS NULL AND i64 NOT BETWEEN 3978899749762854445 AND 2272308341953529029
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t NOT LIKE '' AND t BETWEEN '日本語テキスト' AND ''
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (t = 'x' OR b)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t < 'żółw' AND path LIKE '%nowhere%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (t ILIKE 'unique-1%' AND t LIKE 'alpha%')
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE ((t LIKE 'al_ha%' OR path = 'https://example.com/5/page/1') OR path NOT BETWEEN 'https://example.com/3/page/2513' AND 'https://example.com/7/page/37')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small IS NULL AND path = ''
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (path IS NULL AND path NOT LIKE 'http%_5?q=%')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE i64 <> -1463084322757717681 AND t LIKE 'unique-1%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (small > -1 OR t ILIKE '')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t <= 'alpha'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE t NOT LIKE 'alpha%'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (id NOT BETWEEN 89 AND 349 AND id NOT BETWEEN 331 AND 99 OR i64 <> -3538807272697953389)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (path ILIKE '%/page/4999?q=1%' AND t LIKE 'al_ha%')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE t <> 'alpha' AND small IN (-22) AND d < '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small <> -7 AND t <= 'x' AND t LIKE 'żó%'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (t NOT LIKE 'unique-1%' AND d <> '1945-05-12')
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE ((t ILIKE 'unique-1%' OR f64 BETWEEN 0 AND 0) OR path < 'https://example.com/0/page/0')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (small = 21 OR d = '1945-05-12')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (none IS NULL OR none IS NULL)
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE f64 = 7213
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE t IS NOT NULL
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small NOT IN (-5, -7, -10, 13)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (small IN (-27, 9) OR f64 >= 100000) AND f64 = -9000
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE (d BETWEEN '2060-01-01' AND '1954-11-10' OR d NOT BETWEEN '2060-01-01' AND '2054-11-15')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE small NOT BETWEEN -3 AND -10 AND id <> 560
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE path = 'https://example.com/7/page/37'
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE (f64 > 7213 OR f64 < 7213)
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE path NOT ILIKE 'http%_5?q=%'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE (small <= -6 AND small = -3 OR f64 IN (-9000, 24000.5, 24000.5))
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE i64 BETWEEN -251417743342546884 AND -546366218336367176 AND t <> 'unique-5' AND t LIKE ''
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE t LIKE 'żó%'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (i64 NOT IN (1268091832561452351) OR small <= -10)
SELECT count(*), sum(id), min(path), max(t) FROM s2 WHERE NOT (((path LIKE 'http%_5?q=%' OR f64 > 0) OR f64 < 7213))
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small = -21 AND d IN ('2003-10-21', '1954-11-10', '1945-05-12')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE small IS NULL
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE path <= 'https://example.com/5/page/1' AND t LIKE 'unique-1%'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE small >= -20 AND small NOT BETWEEN 6 AND -15
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE (small >= -1 OR i64 < 1174042950737293583)
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE ts_us::date < date '1969-12-20' AND date_trunc('year', ts_us) >= timestamp '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('hour', d) < timestamp '1970-05-17'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('week', d) = '2049-05-17'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d::date > date '1945-05-12' AND date_trunc('minute', ts_us) < timestamp '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('month', d) = timestamp '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('week', ts_us) >= timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('month', d) = timestamp '2054-11-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT (ts_us::date = date '1969-12-20') AND date_trunc('minute', ts_us) >= '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('week', d) = '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date < date '2060-01-01' AND date_trunc('month', d) >= timestamp '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE extract(year FROM ts_us) > 2054 AND extract(year FROM ts_us) <= 2055
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date > date '1954-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('month', d) > timestamp '2054-11-15'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('week', d) > timestamp '1954-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE ts_us::date = '2049-12-03 00:21:27' AND date_trunc('minute', d) > '2380-04-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('day', ts_us) = '2049-12-03 00:21:27' AND date_trunc('quarter', d) >= timestamp '2054-11-15'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('week', ts_us) <= timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE extract(year FROM d) > 1945 AND date_trunc('year', ts_us) >= timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('week', d) = timestamp '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('hour', d) < '1945-05-17'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE extract(year FROM d) <= 1970
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (date_trunc('hour', d) > '2054-11-15')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('minute', d) < timestamp '1954-01-01' AND extract(year FROM d) < 1954
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE d::date > date '2055-04-01' AND ts_us::date <= date '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('quarter', d) > '2054-11-01' AND date_trunc('hour', d) >= timestamp '2003-10-21'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT (date_trunc('day', ts_us) = timestamp '2049-12-03 00:21:27')
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('hour', d) = '2060-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE extract(year FROM ts_us) <= 1969
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT (date_trunc('month', ts_us) = '2049-12-03 00:21:27')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('month', ts_us) > timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us::date > date '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('minute', d) < '2054-11-01' AND date_trunc('month', d) = '1954-11-10'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE ts_us::date <= date '2380-01-01' AND date_trunc('minute', d) = timestamp '1954-11-10'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('month', ts_us) > timestamp '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('month', ts_us) > timestamp '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT (date_trunc('hour', ts_us) = timestamp '1969-12-20')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE extract(year FROM ts_us) = 2380
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d::date <= date '2055-04-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date > date '2003-10-21'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('month', d) >= timestamp '1954-11-10'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d::date > date '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE extract(year FROM ts_us) = 1969 AND date_trunc('week', d) >= '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('year', ts_us) <> timestamp '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('week', d) < timestamp '2003-10-21'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('week', ts_us) < timestamp '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE NOT (date_trunc('month', ts_us) >= '2380-01-01') AND date_trunc('quarter', ts_us) < '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('quarter', d) < timestamp '2049-11-01'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE extract(year FROM ts_us) = 2380
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE extract(year FROM ts_us) >= 1945 AND ts_us::date >= '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('quarter', ts_us) <> timestamp '1969-12-20' AND date_trunc('month', d) = '1945-05-12'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (extract(year FROM ts_us) <= 1945) AND date_trunc('quarter', ts_us) = timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (ts_us::date >= date '1969-12-20')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE extract(year FROM d) = 2055
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE extract(year FROM d) <> 1969
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE extract(year FROM ts_us) <= 2380
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (date_trunc('day', ts_us) >= '2049-12-03 00:21:27') AND d::date = date '1954-11-10'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE date_trunc('week', d) <> '1969-11-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us::date <= '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE ts_us::date <= '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE d::date = date '2054-11-15'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (date_trunc('month', ts_us) >= timestamp '2049-12-03 00:21:27')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us::date < date '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date <= date '1945-05-12' AND NOT (date_trunc('week', d) < '2003-01-01')
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE extract(year FROM d) < 2049
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us::date = date '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date <= date '2003-05-17'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('quarter', d) = '2054-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE extract(year FROM ts_us) >= 2380
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE NOT (date_trunc('hour', ts_us) >= timestamp '1969-12-20')
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('year', d) < '1970-04-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (extract(year FROM ts_us) >= 1970)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('day', ts_us) < '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE extract(year FROM ts_us) >= 2049
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE NOT (extract(year FROM d) = 2380)
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('minute', ts_us) = timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s3 WHERE date_trunc('hour', ts_us) < '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE ts_us::date <= '2049-12-03 00:21:27'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('hour', ts_us) > timestamp '2380-01-01'
SELECT count(*), sum(id), min(path), max(t) FROM s4 WHERE date_trunc('minute', ts_us) >= '1969-12-20'
SELECT count(*), sum(id), min(path), max(t) FROM s1 WHERE d::date = date '2060-01-01'
