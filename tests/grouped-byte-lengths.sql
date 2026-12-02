\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.grouped_byte_lengths='["id","s"]';
SET LOCAL analytics.byte_length_columns='{"s":"bytes"}';
CREATE TABLE grouped_length_input(id integer, s text);
INSERT INTO grouped_length_input
SELECT CASE WHEN i%5=0 THEN NULL WHEN i%5=1 THEN -2147483648 ELSE i%5 END,
       CASE WHEN i%7=0 THEN NULL WHEN i%7=1 THEN '' WHEN i%7=2 THEN '東京' ELSE 'x' END
FROM generate_series(1,270000) i;
CREATE TEMP TABLE expected AS
SELECT id,avg(octet_length(s))::double precision AS a,count(*) AS n
FROM grouped_length_input WHERE s<>'' GROUP BY id HAVING count(*)>3 ORDER BY a DESC,id;
SELECT analytics.convert_table_sorted('grouped_length_input','length_groups',ARRAY['id']);
DO $$
DECLARE p jsonb; q text:='SELECT id,avg(octet_length(s)) AS a,count(*) AS n FROM length_groups WHERE s<>'''' GROUP BY id HAVING count(*)>3 ORDER BY a DESC,id'; want jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(e)) ORDER BY a DESC,id) INTO want FROM expected e;
    FOR i IN 1..2 LOOP
        p:=analytics.profile_query(q);
        IF NOT (p->'phases_ms' ? 'grouped_byte_lengths') OR p->'rows' IS DISTINCT FROM want THEN
            RAISE EXCEPTION 'grouped summary mismatch or unused: %',p;
        END IF;
    END LOOP;
    p:=analytics.profile_query('SELECT k AS id, mean AS a, total AS n FROM (' || q ||
                               ') AS result(k,mean,total) ORDER BY mean DESC,k');
    IF NOT (p->'phases_ms' ? 'grouped_byte_lengths') OR p->'rows' IS DISTINCT FROM want THEN
        RAISE EXCEPTION 'aliased grouped summary mismatch or unused: %',p;
    END IF;
    p:=analytics.profile_query('SELECT id,avg(octet_length(s)) AS a FROM length_groups WHERE s<>'''' AND id=3 GROUP BY id');
    IF p->'phases_ms' ? 'grouped_byte_lengths' OR jsonb_array_length(p->'rows')<>1 THEN RAISE EXCEPTION 'extra filter admitted'; END IF;
END $$;

CREATE TABLE mixed_input(id integer,s text);
INSERT INTO mixed_input
SELECT CASE WHEN i<=131072 THEN 1 WHEN i%150=0 THEN NULL WHEN i%150=1 THEN -2147483648 ELSE i%150 END,
       CASE WHEN i%7=0 THEN '' WHEN i%11=0 THEN NULL WHEN i%13=0 THEN '東京' ELSE 'é' END
FROM generate_series(1,270000) i;
CREATE TEMP TABLE mixed_expected AS SELECT id,sum(octet_length(s))::double precision/count(*) AS a,count(*) AS n
FROM mixed_input WHERE s<>'' GROUP BY id;
SELECT analytics.convert_table('mixed_input','mixed_lengths');
DO $$
DECLARE p jsonb; want jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(e)) ORDER BY id NULLS LAST) INTO want FROM mixed_expected e;
    p:=analytics.profile_query('SELECT id,avg(octet_length(s)) AS a,count(*) AS n FROM mixed_lengths WHERE s<>'''' GROUP BY id ORDER BY id NULLS LAST');
    IF NOT (p->'phases_ms' ? 'grouped_byte_lengths') OR p->'rows' IS DISTINCT FROM want THEN
        RAISE EXCEPTION 'mixed inline and external grouped lengths differ from heap';
    END IF;
END $$;

-- A damaged extension pointer cannot authorize a partial aggregate.
SAVEPOINT before_invalid_offset;
UPDATE analytics.segments s
SET data = overlay(data placing decode('ffffffffffffffff','hex')
                   from position(convert_to('LAMGLEN2','UTF8') in data) + 18 for 8)
FROM analytics.tables t
WHERE t.id=s.table_id AND t.name='mixed_lengths' AND s.ordinal=1;
DO $$
DECLARE p jsonb; want jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(e)) ORDER BY id NULLS LAST) INTO want FROM mixed_expected e;
    p:=analytics.profile_query('SELECT id,avg(octet_length(s)) AS a,count(*) AS n FROM mixed_lengths WHERE s<>'''' GROUP BY id ORDER BY id NULLS LAST');
    IF p->'phases_ms' ? 'grouped_byte_lengths' OR p->'rows' IS DISTINCT FROM want THEN
        RAISE EXCEPTION 'invalid grouped lengths offset did not fall back to a full scan';
    END IF;
END $$;
ROLLBACK TO before_invalid_offset;

CREATE TABLE unsummarized(id integer,s text);
INSERT INTO unsummarized SELECT CASE WHEN i<=131072 THEN 1 ELSE i%8193 END,'é' FROM generate_series(1,150000) i;
SELECT analytics.convert_table('unsummarized','unsummarized');
DO $$
DECLARE p jsonb;
BEGIN
    p:=analytics.profile_query('SELECT id,avg(octet_length(s)) AS a,count(*) AS n FROM unsummarized WHERE s<>'''' GROUP BY id');
    IF p->'phases_ms' ? 'grouped_byte_lengths' OR jsonb_array_length(p->'rows')<>8193 OR
       (SELECT sum((r->>'n')::bigint) FROM jsonb_array_elements(p->'rows') r)<>150000 THEN
        RAISE EXCEPTION 'incomplete segment was used';
    END IF;
END $$;
CREATE TABLE empty_length_input(id integer,s text);
SELECT analytics.convert_table('empty_length_input','empty_lengths');
DO $$
DECLARE p jsonb;
BEGIN
    p:=analytics.profile_query('SELECT id,count(*) AS n FROM empty_lengths WHERE s<>'''' GROUP BY id');
    IF NOT (p->'phases_ms' ? 'grouped_byte_lengths') OR p->'rows' IS DISTINCT FROM '[]'::jsonb THEN
        RAISE EXCEPTION 'empty summary returned a group';
    END IF;
END $$;

RESET analytics.grouped_byte_lengths;
CREATE TABLE old_length_input(id integer,s text);
INSERT INTO old_length_input VALUES(9,'東京'),(9,NULL);
SELECT analytics.convert_table('old_length_input','old_lengths');
DO $$
DECLARE p jsonb;
BEGIN
    p:=analytics.profile_query('SELECT id,avg(octet_length(s)) AS a,count(*) AS n FROM old_lengths WHERE s<>'''' GROUP BY id');
    IF p->'phases_ms' ? 'grouped_byte_lengths' OR p->'rows' IS DISTINCT FROM '[{"id":9,"a":6,"n":1}]'::jsonb THEN
        RAISE EXCEPTION 'ordinary table read as summarized';
    END IF;
END $$;
ROLLBACK;
