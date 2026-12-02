\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE deform_extra(id bigint, b boolean, v double precision, payload text);
INSERT INTO deform_extra VALUES (-9223372036854775808,true,-1.25,repeat(md5('abc'),4096)),(2,false,0,''),(3,NULL,NULL,NULL);
ALTER TABLE deform_extra ADD COLUMN extra int DEFAULT 91;
SELECT analytics.convert_table('deform_extra','deform_values');
DO $$ DECLARE p jsonb; BEGIN
 SELECT q INTO p FROM analytics.query('SELECT sum(extra) AS e,count(b) AS b,count(payload) AS n,sum(length(payload)) AS l,min(v) AS v,min(id) AS id FROM deform_values') q;
 ASSERT p->>'e'='273' AND p->>'b'='2' AND p->>'n'='2' AND p->>'l'='131072' AND (p->>'v')::float8=-1.25 AND p->>'id'='-9223372036854775808';
END $$;
-- Compare the exact UTF-8 values across short, four-byte-header and external text.
CREATE TABLE deform_text(id int, payload text);
ALTER TABLE deform_text ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO deform_text VALUES (1,NULL),(2,''),(3,'日本語'),(4,repeat('λ',100)),
    (5,(SELECT string_agg(md5(i::text),'界' ORDER BY i) FROM generate_series(1,500) i));
CREATE TEMP TABLE expected_text AS SELECT id,payload FROM deform_text;
SELECT analytics.convert_table('deform_text','deform_strings');
DO $$ BEGIN
    ASSERT NOT EXISTS (
        SELECT 1 FROM expected_text e FULL JOIN
            (SELECT (v->>'id')::int AS id,v->>'payload' AS payload
             FROM analytics.query('SELECT id,payload FROM deform_strings') v) a USING (id)
        WHERE e.id IS NULL OR a.id IS NULL OR e.payload IS DISTINCT FROM a.payload
    );
END $$;
ROLLBACK;
