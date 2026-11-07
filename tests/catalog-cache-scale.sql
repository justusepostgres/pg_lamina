\set ON_ERROR_STOP on
BEGIN;
-- Wide schema gives every segment an 8 KiB footer tail. Repeated segments
-- exercise metadata cardinality, not 100M-row query performance.
DO $$ DECLARE columns text; BEGIN
 SELECT string_agg(format('%s::bigint AS column_%s',i,i),',') INTO columns FROM generate_series(1,200) i;
 EXECUTE 'CREATE TABLE catalog_scale_source AS SELECT ' || columns;
END $$;
SELECT analytics.convert_table('catalog_scale_source','catalog_scale');
INSERT INTO analytics.segments(table_id,ordinal,data)
SELECT s.table_id,n,s.data FROM analytics.segments s CROSS JOIN generate_series(1,1099) n
WHERE s.table_id=(SELECT id FROM analytics.tables WHERE name='catalog_scale') AND s.ordinal=0;
DO $$ DECLARE bytes bigint; BEGIN
 SELECT sum(least(octet_length(data),8192)) INTO bytes FROM analytics.segments
 WHERE table_id=(SELECT id FROM analytics.tables WHERE name='catalog_scale');
 ASSERT bytes > 8*1024*1024, 'Fixture must exceed the retained footer budget';
END $$;
SELECT analytics.profile_query('SELECT count(*) AS n FROM catalog_scale') - 'rows' AS cold;
SELECT analytics.profile_query('SELECT count(*) AS n FROM catalog_scale') - 'rows' AS warm;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM catalog_scale');
 ASSERT (p->'rows'->0->>'n')::bigint=1100;
 ASSERT (p->>'plan_cache_hit')::boolean, 'Large catalog disabled plan reuse';
END $$;
-- Invalidate a segment whose tail was omitted from the retained prefix.
SAVEPOINT before_delete;
DELETE FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='catalog_scale') AND ordinal=1099;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM catalog_scale');
 ASSERT (p->'rows'->0->>'n')::bigint=1099;
 ASSERT NOT (p->>'plan_cache_hit')::boolean;
END $$;
ROLLBACK TO before_delete;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM catalog_scale');
 ASSERT (p->'rows'->0->>'n')::bigint=1100;
 ASSERT NOT (p->>'plan_cache_hit')::boolean;
 p:=analytics.profile_query('SELECT count(*) AS n FROM catalog_scale');
 ASSERT (p->>'plan_cache_hit')::boolean;
END $$;
-- Force metadata misses while leaving some footer tails absent.
SET LOCAL analytics.metadata_cache_mb=1;
SELECT analytics.query('SELECT sum(column_200) AS n FROM catalog_scale');
DO $$ BEGIN
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT sum(column_200) AS n FROM catalog_scale') q)='220000';
END $$;
ROLLBACK;
