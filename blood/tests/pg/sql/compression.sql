-- lamina.storage_compression decides how each column is compressed, whatever writes the part
CREATE EXTENSION pg_lamina;
CREATE TABLE h AS SELECT g AS id, (g * 7919) % 100003 AS i, random_f AS f, g % 3 = 0 AS b, repeat(md5(g::text), 4) AS wide, md5(g::text) AS narrow,
  'k' || g % 10 AS code, g % 5 AS few FROM (SELECT g, sqrt(g)::float8 AS random_f FROM generate_series(1, 20000) g) x;
CREATE FUNCTION codecs(t text) RETURNS TABLE (part bigint, col text) LANGUAGE sql AS $$
  SELECT p.part_id, m[1] || ' ' || m[2] FROM lamina.parts p JOIN lamina.tables t ON t.id = p.table_id,
    regexp_matches(encode(pg_read_binary_file(p.rel_path || '/part.meta'), 'escape'), '"name":"(\w+)"[^{}]*"codec":"(\w+)"', 'g') m
  WHERE t.name = $1 ORDER BY 1, 2 $$;
SELECT lamina.convert_table('h', 'zstd_default');
SELECT * FROM codecs('zstd_default');
SET lamina.storage_compression = 'lz4';
SELECT lamina.convert_table_sorted('h', 'lz4_sorted', ARRAY['code']);
SELECT * FROM codecs('lz4_sorted');
CREATE TABLE more AS SELECT * FROM h LIMIT 3000;
SELECT lamina.append_table('more', 'zstd_default', 'keep');
SELECT * FROM codecs('zstd_default') WHERE part > 0;
SELECT * FROM lamina.query('SELECT count(*) AS c, sum(i) AS i, sum(id) AS s, count(DISTINCT wide) AS w, min(narrow) AS n FROM lz4_sorted WHERE b');
SELECT * FROM lamina.query('SELECT count(*) AS c, sum(i) AS i, sum(id) AS s, count(DISTINCT wide) AS w, min(narrow) AS n FROM zstd_default WHERE b');
