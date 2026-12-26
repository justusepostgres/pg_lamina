-- NULL arguments of the functions that some dialects skip them in, and padded text out of subqueries.
CREATE EXTENSION pg_lamina;
CREATE TABLE h (id int, a int, d float8, t text);
INSERT INTO h VALUES (1, 5, NULL, 'x'), (2, NULL, 1.5, NULL), (3, NULL, NULL, 'z');
SELECT lamina.convert_table('h', 'l');
CREATE FUNCTION b(s text) RETURNS void LANGUAGE plpgsql AS $$ DECLARE r text; d text; BEGIN
  FOREACH d IN ARRAY ARRAY['clickhouse', 'postgres'] LOOP
    PERFORM set_config('lamina.sql_dialect', d, false);
    BEGIN EXECUTE format('SELECT string_agg(q::text, '' '') FROM lamina.query(%L) q', s) INTO r; EXCEPTION WHEN others THEN r := 'error: ' || sqlerrm; END;
    RAISE NOTICE '% %: %', d, s, r;
  END LOOP; END $$;
SELECT b('SELECT greatest(a, 3) AS g, least(a, 3) AS l, greatest(a, d) AS m, greatest(NULL, a) AS n FROM l ORDER BY id');
SELECT b('SELECT greatest(a, id, 2) AS g, least(a, id, 2) AS l, greatest(t, ''y'') AS s FROM l ORDER BY id');
SELECT b('SELECT greatest(d, 0.3) AS g, least(d, 9) AS l FROM l ORDER BY id');
SELECT b('SELECT greatest(d::real, 0.3) AS g FROM l ORDER BY id');
SELECT b('SELECT concat(t, ''-'', a) AS c, coalesce(t, ''none'') AS n, nullif(a, 5) AS z FROM l ORDER BY id');
SELECT b('SELECT t || ''-'' || a AS c FROM l ORDER BY id');
SELECT b('SELECT count(*) AS c FROM (SELECT t::char(5) AS x FROM l) s WHERE x = ''x''');
SELECT b('SELECT x, length(x) AS n, x || ''|'' AS p FROM (SELECT t::char(5) AS x FROM l) s ORDER BY x');
SELECT b('SELECT x, count(*) AS c FROM (SELECT t::char(5) AS x FROM l) s GROUP BY x ORDER BY x');
SELECT b('SELECT x FROM (SELECT t::char(3) AS x FROM l UNION ALL SELECT ''q'' AS x FROM l) s ORDER BY x');
SELECT b('SELECT max(x) AS m, count(DISTINCT x) AS d FROM (SELECT t::char(3) AS x FROM l) s');
SELECT b('SELECT r.id FROM (SELECT t::char(3) AS x FROM l) s JOIN l r ON s.x = r.t ORDER BY 1');
SELECT b('WITH c AS (SELECT t::char(3) AS x FROM l) SELECT x FROM c WHERE x IN (''z'', ''q'') OR x LIKE ''x%''');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT coalesce(t::char(3), ''n'') AS x FROM l) s ORDER BY 1');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT CASE WHEN id = 1 THEN t::char(3) ELSE t::char(4) END AS x FROM l) s ORDER BY 1');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT first_value(t::char(3)) OVER (ORDER BY id) AS x FROM l) s ORDER BY 1');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT min(t::char(3)) AS x FROM l GROUP BY id) s ORDER BY 1');
SELECT b('SELECT (SELECT t::char(3) FROM l ORDER BY id LIMIT 1) || ''.'' AS p FROM l LIMIT 1');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT CASE WHEN id = 1 THEN t::char(3) ELSE t END AS x FROM l) s ORDER BY 1');
SELECT b('SELECT x || ''.'' AS p FROM (SELECT CASE WHEN id = 1 THEN t::char(3) ELSE ''lit'' END AS x FROM l) s ORDER BY 1');
SELECT b('SELECT CASE WHEN id = 1 THEN t::char(3) ELSE t END || ''.'' AS p, CASE WHEN id = 1 THEN t::char(3) END || ''.'' AS q FROM l ORDER BY id');
SELECT b('SELECT CASE WHEN id = 1 THEN t::char(3) ELSE t END AS p, CASE WHEN id = 1 THEN t::char(3) ELSE ''lit'' END AS q FROM l ORDER BY id');
