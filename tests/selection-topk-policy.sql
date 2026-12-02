\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE selection_topk_source AS
 SELECT i::bigint id,(i%7)::bigint v FROM generate_series(1,131073) i;
CREATE TEMP TABLE selection_topk_expected AS
 SELECT jsonb_agg(to_jsonb(r) ORDER BY id DESC) AS rows FROM
 (SELECT id,v FROM selection_topk_source WHERE v>2 ORDER BY id DESC LIMIT 10 OFFSET 3) r;
SELECT analytics.convert_table('selection_topk_source','selection_topk_fixture');
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.physical_plan_cache=on;
DO $$ DECLARE p jsonb; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query('SELECT id,v FROM selection_topk_fixture WHERE v>2 ORDER BY id DESC LIMIT 10 OFFSET 3');
  ASSERT p->'rows'=(SELECT rows FROM selection_topk_expected);
  ASSERT p->'condition_cache'->'row_selections'->>'bypass_reason'='raw_topk',p::text;
  ASSERT (p->'condition_cache'->'row_selections'->>'capture_scans')::int=0;
  ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files')::int=0;
 END LOOP;
END $$;
ROLLBACK;
