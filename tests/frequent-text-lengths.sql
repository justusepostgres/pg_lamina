\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.frequent_text_lengths='["key","value"]';
CREATE TABLE text_summary_source AS SELECT
    CASE WHEN i%29=0 THEN NULL WHEN i%3=0 THEN '' WHEN i%5=0 THEN 'long' ELSE 'α' END AS key,
    CASE WHEN i%11=0 THEN NULL WHEN i%13=0 THEN '' WHEN i%17=0 THEN '東京' ELSE i::text END AS value
FROM generate_series(1,150000) i;
SELECT analytics.convert_table('text_summary_source','text_lengths');
CREATE FUNCTION pg_temp.check_lengths(q text, eligible boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE base jsonb; actual jsonb;
BEGIN
    PERFORM set_config('analytics.use_grouped_byte_lengths','off',true);
    base:=analytics.profile_query(q);
    PERFORM set_config('analytics.use_grouped_byte_lengths','on',true);
    actual:=analytics.profile_query(q);
    IF base->'rows' IS DISTINCT FROM actual->'rows' OR
        (actual->'phases_ms' ? 'grouped_byte_lengths') <> eligible THEN
        RAISE EXCEPTION 'unexpected group summary result for %: %',q,actual;
    END IF;
END;
$$;
SELECT pg_temp.check_lengths($q$SELECT key,avg(octet_length(value)),count(*) n,min(value) m FROM text_lengths WHERE value<>'' GROUP BY key HAVING count(*)>500 ORDER BY n,key$q$,true);
SELECT pg_temp.check_lengths($q$SELECT * FROM (SELECT key,count(*) n FROM text_lengths WHERE value<>'' GROUP BY key HAVING count(*)>1000000 ORDER BY n) a(k,c)$q$,true);
SELECT pg_temp.check_lengths($q$SELECT key,min(value),count(*) n FROM text_lengths WHERE value<>'' GROUP BY key ORDER BY n,key$q$,false);
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n FROM text_lengths GROUP BY key HAVING count(*)>500 ORDER BY n,key$q$,false);
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n FROM text_lengths WHERE value<>'' GROUP BY key HAVING count(*)<100000 ORDER BY n,key$q$,false);
-- An untracked key can qualify, so its bucket prevents using the summary.
CREATE TABLE uncovered AS SELECT repeat('x',600) AS key,'ab'::text AS value FROM generate_series(1,350);
SELECT analytics.convert_table('uncovered','uncovered_keys');
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n,min(value) FROM uncovered_keys WHERE value<>'' GROUP BY key HAVING count(*)>349 ORDER BY n,key$q$,false);
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n,min(value) FROM uncovered_keys WHERE value<>'' GROUP BY key HAVING count(*)>350 ORDER BY n,key$q$,true);
CREATE TABLE oversized AS SELECT 'a'::text AS key,repeat('β',20000) AS value;
SELECT analytics.convert_table('oversized','oversized_min');
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n,min(value) FROM oversized_min WHERE value<>'' GROUP BY key HAVING count(*)>0 ORDER BY n,key$q$,false);
-- Different sampled dictionaries cannot be merged by rank. The scan still sees both segments.
CREATE TABLE other_source AS SELECT 'different'::text AS key,'x'::text AS value;
SELECT analytics.convert_table('other_source','other_lengths');
INSERT INTO analytics.segments(table_id,ordinal,data)
SELECT t.id,2,p.data FROM analytics.tables t, analytics.segments p
JOIN analytics.tables u ON u.id=p.table_id
WHERE t.name='text_lengths' AND u.name='other_lengths' AND p.ordinal=0;
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n,min(value) FROM text_lengths WHERE value<>'' GROUP BY key HAVING count(*)>0 ORDER BY key NULLS FIRST$q$,false);
-- The header follows existing integer and text indexes when both are configured.
SET LOCAL analytics.frequency_column='key';
SET LOCAL analytics.frequency_distinct_column='uid';
SET LOCAL analytics.grouped_byte_lengths='["id","value"]';
SET LOCAL analytics.grouped_distinct_pairs='["id","uid"]';
CREATE TABLE indexed_source AS SELECT (i%3)::int id,i::bigint uid, (i%5)::text AS key,'x'::text AS value
FROM generate_series(1,7000)i;
SELECT analytics.convert_table_sorted('indexed_source','indexed_text',ARRAY['key']);
SELECT pg_temp.check_lengths($q$SELECT key,count(*) n,min(value) FROM indexed_text WHERE value<>'' GROUP BY key HAVING count(*)>1 ORDER BY key$q$,true);
SELECT pg_temp.check_lengths($q$SELECT id,count(*) n,avg(octet_length(value)) FROM indexed_text WHERE value<>'' GROUP BY id ORDER BY id$q$,true);
DO $$
DECLARE p jsonb;
BEGIN
    p := analytics.profile_query('SELECT id,count(DISTINCT uid) AS n FROM indexed_text GROUP BY id ORDER BY id');
    ASSERT p->'rows'='[{"id":0,"n":2333},{"id":1,"n":2334},{"id":2,"n":2333}]'::jsonb;
    ASSERT (p#>>'{cache_usage,grouped_distinct_lists,prepared_pairs}')::int=7000;
END $$;
ROLLBACK;
