\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE conjunct_source AS
 SELECT i::bigint id,
        CASE WHEN i%97=0 THEN NULL WHEN i%1024=0 THEN 'needle' ELSE 'hay' END marker,
        CASE WHEN i%3=0 THEN NULL ELSE i%7 END bucket
 FROM generate_series(1,262145) i;
CREATE TEMP TABLE conjunct_expected AS
 SELECT 'SELECT count(*) AS n,sum(id) AS s FROM conjunct_fixture WHERE '||clause AS query,
        clause, narrowed FROM (VALUES
        ('marker LIKE ''%needle%'' AND bucket > 1',true),
        ('marker LIKE ''%needle%'' AND bucket IS NULL',true),
        ('marker LIKE ''%needle%'' OR bucket IS NULL',false)
 ) AS cases(clause,narrowed);
ALTER TABLE conjunct_expected ADD COLUMN expected jsonb;
DO $$ DECLARE r record; result jsonb; BEGIN
 FOR r IN SELECT * FROM conjunct_expected LOOP
  EXECUTE 'SELECT jsonb_agg(to_jsonb(t)) FROM ('||replace(r.query,'FROM conjunct_fixture','FROM conjunct_source')||') t' INTO result;
  UPDATE conjunct_expected SET expected=result WHERE clause=r.clause;
 END LOOP;
END $$;
CREATE TEMP TABLE dense_count AS SELECT count(*) AS n FROM conjunct_source WHERE marker LIKE '%hay%';
SELECT analytics.convert_table('conjunct_source','conjunct_fixture');
SET LOCAL analytics.row_selection_cache=on;
SET LOCAL analytics.condition_cache=on;
SET LOCAL analytics.condition_count_cache=off;
DO $$ DECLARE p jsonb; r record; BEGIN
 PERFORM analytics.profile_query('SELECT count(*) FROM conjunct_fixture WHERE marker LIKE ''%needle%''');
 FOR r IN SELECT * FROM conjunct_expected ORDER BY narrowed DESC,clause LOOP
  FOR i IN 1..2 LOOP
   p:=analytics.profile_query(r.query);
   ASSERT p->'rows'=r.expected,r.query;
   IF i=1 THEN
    ASSERT ((p#>>'{condition_cache,row_selections,conjunct_files}')::int>0)=r.narrowed,p::text;
   END IF;
  END LOOP;
 END LOOP;
END $$;
-- Replay a dense, zero-column scan across multiple output batches.
SET LOCAL analytics.profile_execution=on;
DO $$ DECLARE p jsonb; query text:='SELECT count(*) AS n FROM conjunct_fixture WHERE marker LIKE ''%hay%'''; BEGIN
 PERFORM analytics.profile_query(query);
 p:=analytics.profile_query(query);
 ASSERT (p->'rows'->0->>'n')::bigint=(SELECT n FROM dense_count);
 ASSERT (p#>>'{condition_cache,row_selections,reuse_files}')::int>0,p::text;
 ASSERT p->>'execution_plan' LIKE '%file_streams_opened=0%',p::text;
 ASSERT (p->>'read_bytes')::bigint=0,p::text;
END $$;
ROLLBACK;
