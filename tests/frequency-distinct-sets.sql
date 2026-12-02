\set ON_ERROR_STOP on
BEGIN;
LOAD 'pg_analytics';
SET LOCAL analytics.frequency_column='phrase';
SET LOCAL analytics.frequency_distinct_column='userid';
SET LOCAL analytics.frequency_summary=on;
CREATE TABLE set_input (phrase text, userid bigint, other bigint);
INSERT INTO set_input
SELECT CASE WHEN i%1000=0 THEN 'A' WHEN i%501=0 THEN 'β' WHEN i%601=0 THEN 'ω'
            WHEN i%4=0 THEN NULL ELSE '' END,
       CASE WHEN i%5<>1 THEN (i%811-400)::bigint END, 1
FROM generate_series(1,270001) i;
INSERT INTO set_input VALUES ('A',-9223372036854775808),('β',9223372036854775807),('β',NULL);
CREATE TEMP TABLE set_expected AS
SELECT jsonb_agg(to_jsonb(t) ORDER BY n DESC,s) AS rows FROM (
 SELECT phrase AS s,count(DISTINCT userid) AS n FROM set_input
 WHERE phrase<>'' GROUP BY phrase ORDER BY n DESC,s LIMIT 2) t;
SELECT analytics.convert_table('set_input','set_lookup');
DO $$
DECLARE result jsonb;
BEGIN
 result := analytics.profile_query($q$SELECT phrase AS s,count(DISTINCT userid) AS n
     FROM set_lookup WHERE phrase<>'' GROUP BY phrase ORDER BY n DESC,s LIMIT 2$q$);
 ASSERT result->'rows' = (SELECT rows FROM set_expected),result::text;
 ASSERT result#>>'{exact_top_count,strategy}'='frequent_group_distinct_sets',result::text;
 result := analytics.profile_query($q$SELECT count(DISTINCT userid) AS users,phrase AS word
     FROM set_lookup WHERE phrase<>'' GROUP BY phrase ORDER BY users DESC,word LIMIT 1$q$);
 ASSERT result->'rows' = (SELECT jsonb_build_array(jsonb_build_object(
     'users',rows->0->'n','word',rows->0->'s')) FROM set_expected),result::text;
 ASSERT (result#>>'{exact_top_count,distinct_counts_hit}')::boolean IS TRUE,result::text;
 result := analytics.profile_query($q$SELECT phrase AS s,count(DISTINCT other) AS n
     FROM set_lookup WHERE phrase<>'' GROUP BY phrase ORDER BY n DESC,s LIMIT 2$q$);
 ASSERT result->'rows'='[{"s":"A","n":1},{"s":"β","n":1}]'::jsonb,result::text;
 ASSERT result#>>'{exact_top_count,strategy}' IS DISTINCT FROM 'frequent_group_distinct_sets';
END $$;
-- A segment whose set header names a different source must use the ordinary scan.
DO $$
DECLARE result jsonb; changed integer;
BEGIN
 UPDATE analytics.segments s SET data=set_byte(data,
      position(convert_to('LAMFSET1','UTF8') in data)-1+29,ascii('x'))
 FROM analytics.tables t
 WHERE t.id=s.table_id AND t.name='set_lookup' AND s.ordinal=0
   AND position(convert_to('LAMFSET1','UTF8') in data)>0;
 GET DIAGNOSTICS changed = ROW_COUNT;
 ASSERT changed=1;
 result := analytics.profile_query($q$SELECT phrase AS s,count(DISTINCT userid) AS n
     FROM set_lookup WHERE phrase<>'' GROUP BY phrase ORDER BY n DESC,s LIMIT 2$q$);
 ASSERT result->'rows' = (SELECT rows FROM set_expected),result::text;
 ASSERT result#>>'{exact_top_count,strategy}' IS DISTINCT FROM 'frequent_group_distinct_sets';
END $$;
-- A dense segment exceeds the optional payload budget. Its rows still contribute.
CREATE TABLE dense_set_input AS SELECT CASE WHEN i%2=0 THEN 'x' ELSE 'y' END phrase,
 i::bigint AS userid FROM generate_series(1,131075) i;
SELECT analytics.convert_table('dense_set_input','dense_set_lookup');
DO $$
DECLARE result jsonb;
BEGIN
 result:=analytics.profile_query($q$SELECT phrase AS s,count(DISTINCT userid) AS n
    FROM dense_set_lookup WHERE phrase<>'' GROUP BY phrase ORDER BY n DESC,s LIMIT 1$q$);
 ASSERT result->'rows'='[{"s":"y","n":65538}]'::jsonb,result::text;
 ASSERT result#>>'{exact_top_count,strategy}' IS DISTINCT FROM 'frequent_group_distinct_sets';
END $$;
CREATE TABLE invalid_set_input(phrase text, userid integer);
DO $$
BEGIN
 BEGIN
   PERFORM analytics.convert_table('invalid_set_input','invalid_sets');
   RAISE EXCEPTION 'expected conversion to reject integer distinct column';
 EXCEPTION WHEN OTHERS THEN
   IF SQLERRM NOT LIKE '%requires a bigint column%' THEN RAISE; END IF;
 END;
 PERFORM set_config('analytics.frequency_column','',true);
 BEGIN
   PERFORM analytics.convert_table('invalid_set_input','invalid_sets');
   RAISE EXCEPTION 'expected conversion to reject missing frequency column';
 EXCEPTION WHEN OTHERS THEN
   IF SQLERRM NOT LIKE '%requires analytics.frequency_column%' THEN RAISE; END IF;
 END;
 ASSERT to_regclass('invalid_set_input') IS NOT NULL;
 ASSERT NOT EXISTS(SELECT FROM analytics.tables WHERE name='invalid_sets');
END $$;
ROLLBACK;
