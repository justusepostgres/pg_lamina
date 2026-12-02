\set ON_ERROR_STOP on
LOAD 'pg_analytics';
BEGIN;
CREATE TABLE selection_metrics_source AS
 SELECT i::bigint id,CASE WHEN i%7=0 THEN NULL ELSE i::bigint END payload
 FROM generate_series(1,131073) i;
CREATE TEMP TABLE selection_metrics_expected AS
 SELECT jsonb_build_array(jsonb_build_object('n',count(*),'s',sum(payload))) AS rows
 FROM selection_metrics_source WHERE id%3=0;
SELECT analytics.convert_table('selection_metrics_source','selection_metrics_fixture');
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.physical_plan_cache=on;
SET LOCAL analytics.profile_execution=on;
DO $$ DECLARE p jsonb; plan text; BEGIN
 FOR attempt IN 1..3 LOOP
  p:=analytics.profile_query('SELECT COUNT(*) AS n,SUM(payload) AS s FROM selection_metrics_fixture WHERE id%3=0');
  ASSERT p->'rows'=(SELECT rows FROM selection_metrics_expected);
  IF attempt>1 THEN
   ASSERT (p->'condition_cache'->'row_selections'->>'reuse_files')::int=2;
   plan:=p->>'execution_plan';
   ASSERT position('LazySelectionExec:' in plan)>0;
   ASSERT position('selector_build_time=' in plan)>0;
   ASSERT position('file_stream_setup_time=' in plan)>0;
   ASSERT position('file_stream_poll_time=' in plan)>0;
   ASSERT position('selector_runs=' in plan)>0;
   ASSERT position('file_streams_opened=2' in plan)>0;
   ASSERT position('file_streams_finished=2' in plan)>0;
   ASSERT position('file_stream_errors=0' in plan)>0;
   ASSERT position('file_streams_cancelled=0' in plan)>0;
  END IF;
 END LOOP;
END $$;
ROLLBACK;
