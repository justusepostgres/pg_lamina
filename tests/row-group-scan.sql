\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.row_group_rows=8192;
SET LOCAL analytics.row_group_scan=on;
SET LOCAL analytics.condition_cache=on;
CREATE TABLE row_group_source AS
 SELECT i::bigint AS id,
 CASE WHEN i % 65536 = 0 OR i=262145 THEN 'needle/'||i::text ELSE md5(i::text) END AS payload
 FROM generate_series(1,262145) i;
SELECT analytics.convert_table('row_group_source','row_group_fixture');
-- Every file has a matching row; whole-file negative caching cannot explain
-- the expected warm hits. SUM forces actual data scans for cardinality checks.
DO $$ DECLARE cold jsonb; warm jsonb; BEGIN
 cold:=analytics.profile_query('SELECT count(*) AS n, sum(id) AS s FROM row_group_fixture WHERE payload LIKE ''%needle%''');
 warm:=analytics.profile_query('SELECT count(*) AS n, sum(id) AS s FROM row_group_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (cold->'rows'->0->>'n')::bigint=5;
 ASSERT cold->'rows'=warm->'rows';
 ASSERT (warm->'condition_cache'->>'hits')::bigint>=20, 'row-group negatives were not reused';
 ASSERT (warm->>'read_bytes')::bigint<(cold->>'read_bytes')::bigint;
 ASSERT (SELECT (q->>'s')::bigint FROM analytics.query('SELECT sum(id) AS s FROM row_group_fixture WHERE id>0') q)=34360131585;
END $$;
SET LOCAL analytics.row_group_scan=off;
DO $$ BEGIN
 ASSERT (SELECT (q->>'n')::bigint FROM analytics.query('SELECT count(*) AS n FROM row_group_fixture WHERE payload LIKE ''%needle%''') q)=5;
END $$;
SET LOCAL analytics.row_group_scan=on;
SAVEPOINT replacement;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='row_group_fixture') AND ordinal=2)
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='row_group_fixture') AND ordinal=0;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM row_group_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (p->'rows'->0->>'n')::bigint=4;
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
END $$;
ROLLBACK TO replacement;
DO $$ BEGIN
 ASSERT (SELECT (q->>'n')::bigint FROM analytics.query('SELECT count(*) AS n FROM row_group_fixture WHERE payload LIKE ''%needle%''') q)=5;
END $$;
SELECT analytics.query('SELECT id FROM row_group_fixture WHERE payload LIKE ''%'' LIMIT 1');
DO $$ BEGIN
 ASSERT (SELECT (q->>'n')::bigint FROM analytics.query('SELECT count(*) AS n FROM row_group_fixture WHERE payload LIKE ''%''') q)=262145;
END $$;
-- Small metadata budget and disabled retention must preserve correctness.
SET LOCAL analytics.metadata_cache_mb=1;
SET LOCAL analytics.metadata_cache=off;
DO $$ BEGIN
 ASSERT (SELECT (q->>'s')::bigint FROM analytics.query('SELECT sum(id) AS s FROM row_group_fixture WHERE id>0') q)=34360131585;
END $$;
SET LOCAL analytics.metadata_cache=on;
SET LOCAL analytics.row_group_rows=1024;
CREATE TABLE row_group_ordered_source AS SELECT (i/3)::bigint AS g, i::bigint AS id FROM generate_series(0,32768) i;
SELECT analytics.convert_table_sorted('row_group_ordered_source','row_group_ordered',ARRAY['g','id']);
DO $$ DECLARE result jsonb; expected jsonb; BEGIN
 SELECT jsonb_agg(jsonb_build_object('g',i,'n',3) ORDER BY i) INTO expected FROM generate_series(1000,1009) i;
 FOR iteration IN 1..5 LOOP
  result:=analytics.profile_query('SELECT g,count(*) AS n FROM row_group_ordered WHERE id>=0 GROUP BY g ORDER BY g LIMIT 10 OFFSET 1000');
  ASSERT result->'rows'=expected, 'ordered aggregate/OFFSET corrupted by range splitting';
 END LOOP;
END $$;
ROLLBACK;
