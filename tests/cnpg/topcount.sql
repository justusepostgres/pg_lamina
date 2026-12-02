\set ON_ERROR_STOP on
CREATE EXTENSION pg_analytics;
BEGIN;
CREATE TABLE topcount_source AS
 SELECT CASE WHEN i<=30000 THEN 'alpha' WHEN i<=50000 THEN 'βeta'
             WHEN i<=65000 THEN NULL ELSE 'rare-'||i::text END AS tag
 FROM generate_series(1,70000) i;
CREATE TABLE topcount_expected AS
 SELECT jsonb_strip_nulls(jsonb_agg(jsonb_build_object('tag',tag,'n',n)
        ORDER BY n DESC,tag ASC NULLS FIRST)) AS rows
 FROM (SELECT tag,count(*) AS n FROM topcount_source GROUP BY tag
       ORDER BY n DESC,tag ASC NULLS FIRST LIMIT 3) q;
SELECT analytics.convert_table('topcount_source','topcount_fixture');
CREATE TABLE topcount_segments AS
 SELECT t.name,s.ordinal,encode(sha256(s.data),'hex') AS sha256
 FROM analytics.tables t JOIN analytics.segments s ON s.table_id=t.id;
COMMIT;
