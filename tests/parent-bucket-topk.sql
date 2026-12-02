\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.parent_bucket_topk=on;
CREATE TABLE pb_source(uid bigint, part bigint, ts timestamp, label text);
INSERT INTO pb_source SELECT i::bigint<<11, i%31, timestamp '1953-01-01' + i*interval '1 minute', NULL FROM generate_series(1,3000) i;
INSERT INTO pb_source SELECT CASE WHEN k=1 THEN NULL WHEN k=2 THEN '-9223372036854775808'::bigint ELSE -k END,
    CASE WHEN k=2 THEN NULL ELSE '-9223372036854775808'::bigint END,
    CASE WHEN k=2 THEN NULL ELSE timestamp '1953-01-01' END,
    CASE WHEN k=3 THEN NULL ELSE '東京'||k END
FROM generate_series(1,6) k CROSS JOIN LATERAL generate_series(1,500+k) n;
SELECT analytics.convert_table('pb_source','parent_groups');

DO $$
DECLARE q text; active jsonb; ordinary jsonb;
BEGIN
    FOREACH q IN ARRAY ARRAY[
        'SELECT uid,part,label,count(*) c FROM parent_groups GROUP BY uid,part,label ORDER BY c DESC,uid,part,label LIMIT 5',
        'SELECT count(*) n,extract(minute from ts) m,uid,label FROM parent_groups GROUP BY uid,m,label ORDER BY n DESC,uid,m,label LIMIT 6'
    ] LOOP
        PERFORM set_config('analytics.parent_bucket_topk','on',true);
        active:=analytics.profile_query(q);
        PERFORM set_config('analytics.parent_bucket_topk','off',true);
        ordinary:=analytics.profile_query(q);
        ASSERT active#>'{exact_top_count,used}'='true'::jsonb,active->'exact_top_count';
        ASSERT active->'rows'=ordinary->'rows';
    END LOOP;
END $$;
-- Only one bucket beats the count of the largest excluded bucket.
-- The surviving primary key can be pushed directly into the Parquet scan.
CREATE TABLE pb_vote AS
SELECT (i::bigint<<11) uid, 0::bigint part, 's'::text label FROM generate_series(1,3000) i
UNION ALL SELECT 2048::bigint,0::bigint,'s' FROM generate_series(1,300);
SELECT analytics.convert_table('pb_vote','parent_vote');
SET LOCAL analytics.parent_bucket_topk=on;
DO $$
DECLARE p jsonb; q text := 'SELECT uid,part,label,count(*) c FROM parent_vote GROUP BY uid,part,label ORDER BY c DESC,uid LIMIT 1';
BEGIN
    p:=analytics.profile_query(q);
    ASSERT p#>>'{exact_top_count,primary_filter}'='true',p->'exact_top_count';
    ASSERT p#>>'{exact_top_count,filter_keys}'='1';
    ASSERT p->'rows'='[{"uid":2048,"part":0,"label":"s","c":301}]'::jsonb;
    p:=analytics.profile_query(q);
    ASSERT p#>>'{exact_top_count,cache_hit}'='true';
    PERFORM set_config('analytics.metadata_cache','off',true);
    PERFORM set_config('analytics.memory_limit_mb','8',true);
    p:=analytics.profile_query(q);
    ASSERT p#>>'{exact_top_count,used}'='false';
    ASSERT p->'rows'='[{"uid":2048,"part":0,"label":"s","c":301}]'::jsonb;
    PERFORM set_config('analytics.memory_limit_mb','256',true);
    PERFORM set_config('analytics.metadata_cache','on',true);
    p:=analytics.profile_query(q);
    p:=analytics.profile_query(q);
    ASSERT p#>>'{exact_top_count,cache_hit}'='true';
END $$;
-- Reusing the SQL and destination name after conversion must discover new keys.
DELETE FROM analytics.tables WHERE name='parent_vote';
CREATE TABLE pb_new AS SELECT (i::bigint<<11) uid, 0::bigint part, 's'::text label FROM generate_series(1,3000) i
UNION ALL SELECT 4096::bigint,0::bigint,'s' FROM generate_series(1,600);
SELECT analytics.convert_table('pb_new','parent_vote');
DO $$
DECLARE p jsonb;
BEGIN
    p:=analytics.profile_query('SELECT uid,part,label,count(*) c FROM parent_vote GROUP BY uid,part,label ORDER BY c DESC,uid LIMIT 1');
    ASSERT p#>>'{exact_top_count,cache_hit}'='false';
    ASSERT p->'rows'='[{"uid":4096,"part":0,"label":"s","c":601}]'::jsonb;
END $$;
CREATE TABLE pb_ties AS SELECT (i::bigint<<11) uid,0::bigint part,'x'::text label FROM generate_series(1,1000) i;
SELECT analytics.convert_table('pb_ties','parent_ties');
DO $$
DECLARE q text; a jsonb; b jsonb;
BEGIN
    FOREACH q IN ARRAY ARRAY[
        'SELECT uid,part,label,count(*) c FROM parent_ties GROUP BY uid,part,label ORDER BY c DESC,uid LIMIT 1',
        'SELECT uid,part,label,count(*) c FROM parent_groups GROUP BY uid,part,label ORDER BY c DESC,uid LIMIT 5 OFFSET 1',
        'SELECT uid,part,label,count(label) c FROM parent_groups GROUP BY uid,part,label ORDER BY c DESC,uid,part,label LIMIT 5'
    ] LOOP
        PERFORM set_config('analytics.parent_bucket_topk','on',true);
        a:=analytics.profile_query(q);
        PERFORM set_config('analytics.parent_bucket_topk','off',true);
        b:=analytics.profile_query(q);
        ASSERT a#>'{exact_top_count,used}'='false'::jsonb,a->'exact_top_count';
        ASSERT a->'rows'=b->'rows';
    END LOOP;
END $$;
ROLLBACK;
