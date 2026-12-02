\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE schema_cache_source AS SELECT 7::bigint AS id;
CREATE TABLE schema_cache_changed AS SELECT 'changed'::text AS label;
SELECT lamina.convert_table('schema_cache_source', 'schema_cache_a');
SELECT lamina.convert_table('schema_cache_changed', 'schema_cache_b');
DO $$ BEGIN
  ASSERT (SELECT q->>'id' FROM lamina.query('SELECT * FROM schema_cache_a') q) = '7';
  ASSERT (SELECT q->>'id' FROM lamina.query('SELECT * FROM schema_cache_a') q) = '7';
END $$;
SAVEPOINT original_schema;
UPDATE lamina.segments SET data=(
  SELECT data FROM lamina.segments
  WHERE table_id=(SELECT id FROM lamina.tables WHERE name='schema_cache_b') AND ordinal=0)
WHERE table_id=(SELECT id FROM lamina.tables WHERE name='schema_cache_a') AND ordinal=0;
DO $$ BEGIN
  ASSERT (SELECT q->>'label' FROM lamina.query('SELECT label FROM schema_cache_a') q) = 'changed';
  ASSERT (SELECT q->>'label' FROM lamina.query('SELECT * FROM schema_cache_a') q) = 'changed';
END $$;
ROLLBACK TO original_schema;
SET LOCAL lamina.statistics_cache_mb=64;
DO $$ BEGIN
  ASSERT (SELECT q->>'id' FROM lamina.query('SELECT id FROM schema_cache_a') q) = '7';
END $$;
SET LOCAL lamina.statistics_cache_mb=1;
DO $$ BEGIN
  ASSERT (SELECT q->>'id' FROM lamina.query('SELECT id FROM schema_cache_a') q) = '7';
END $$;
DO $$ DECLARE profile jsonb; BEGIN
  PERFORM lamina.profile_query('SELECT count(*) AS n FROM schema_cache_a');
  profile := lamina.profile_query('SELECT count(*) AS n FROM schema_cache_a');
  ASSERT (profile->'rows'->0->>'n')::bigint = 1;
  ASSERT (profile->>'read_bytes')::bigint = 0, 'Warm count reread segment bytes';
  ASSERT (profile->>'read_requests')::bigint = 0, 'Warm count reread segment ranges';
END $$;
-- Budget changes must replace the caches, including the previously warmed plan.
DO $$ DECLARE budget integer; profile jsonb; BEGIN
  FOREACH budget IN ARRAY ARRAY[1,128,32] LOOP
    PERFORM set_config('lamina.metadata_cache_mb',budget::text,true);
    profile := lamina.profile_query('SELECT count(*) AS n FROM schema_cache_a');
    ASSERT (profile->'rows'->0->>'n')::bigint = 1;
    ASSERT NOT (profile->>'plan_cache_hit')::boolean;
    profile := lamina.profile_query('SELECT count(*) AS n FROM schema_cache_a');
    ASSERT (profile->>'plan_cache_hit')::boolean;
  END LOOP;
END $$;
SET LOCAL lamina.metadata_cache=off;
DO $$ BEGIN
  ASSERT (SELECT q->>'id' FROM lamina.query('SELECT * FROM schema_cache_a') q) = '7';
  ASSERT (lamina.profile_query('SELECT count(*) AS n FROM schema_cache_a')->>'read_bytes')::bigint > 0;
END $$;
ROLLBACK;
