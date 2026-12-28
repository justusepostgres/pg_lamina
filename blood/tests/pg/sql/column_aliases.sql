-- FROM t AS e(x, ...) names the first columns, as in PostgreSQL. The Rust version refuses these.
CREATE EXTENSION pg_lamina;
CREATE TABLE h (a int, b text, c int);
INSERT INTO h VALUES (1, 'x', 10), (2, 'y', 20);
SELECT lamina.convert_table('h', 'l');
SELECT lamina.query('SELECT x, b, c FROM l AS e(x) ORDER BY x');
SELECT lamina.query('SELECT e.x, y FROM l AS e(x, y) WHERE x = 2');
SELECT lamina.query('SELECT a FROM l AS e(x)');
SELECT lamina.query('SELECT x + y AS s FROM (SELECT a, c FROM l) AS e(x, y) ORDER BY s');
SELECT lamina.query('SELECT x FROM l AS e(x, y, z, w)');
