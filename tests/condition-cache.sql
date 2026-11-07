\set ON_ERROR_STOP on
BEGIN;
SET LOCAL analytics.condition_cache=on;
CREATE TABLE condition_source AS
 SELECT i::bigint AS id, CASE WHEN i=262145 THEN 'needle/'||i::text ELSE md5(i::text) END AS payload
 FROM generate_series(1,262145) i;
CREATE TEMP TABLE condition_expected AS SELECT count(*) AS n FROM condition_source WHERE payload LIKE '%a%';
SELECT analytics.convert_table('condition_source','condition_fixture');
DO $$ DECLARE cold jsonb; warm jsonb; BEGIN
 cold:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 warm:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (cold->'rows'->0->>'n')::bigint=1;
 ASSERT cold->'rows'=warm->'rows';
 ASSERT (cold->'condition_cache'->>'entries')::bigint>0, 'no completed negative ranges learned';
 ASSERT (warm->'condition_cache'->>'hits')::bigint>0, 'negative ranges not reused';
 ASSERT (warm->>'read_bytes')::bigint < (cold->>'read_bytes')::bigint;
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%a%''') q)::bigint=(SELECT n FROM condition_expected);
END $$;
SAVEPOINT before_replace;
UPDATE analytics.segments SET data=(SELECT data FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='condition_fixture') AND ordinal=2)
WHERE table_id=(SELECT id FROM analytics.tables WHERE name='condition_fixture') AND ordinal=0;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (p->'rows'->0->>'n')::bigint=2, 'stale negative entry after replacement';
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
END $$;
ROLLBACK TO before_replace;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (p->'rows'->0->>'n')::bigint=1;
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (p->'condition_cache'->>'hits')::bigint>0;
END $$;
SET LOCAL analytics.condition_cache=off;
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%needle%''');
 ASSERT (p->'rows'->0->>'n')::bigint=1;
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
END $$;
SET LOCAL analytics.condition_cache=on;
-- LIMIT cancellation cannot teach that unconsumed data is empty.
SELECT analytics.query('SELECT id FROM condition_fixture WHERE payload LIKE ''%'' LIMIT 1');
DO $$ BEGIN
 ASSERT (SELECT q->>'n' FROM analytics.query('SELECT count(*) AS n FROM condition_fixture WHERE payload LIKE ''%''') q)::bigint=262145;
END $$;
-- Volatile filters must not be retained as static negative observations.
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE random() < -1');
 ASSERT (p->'rows'->0->>'n')::bigint=0;
 p:=analytics.profile_query('SELECT count(*) AS n FROM condition_fixture WHERE random() < -1');
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
END $$;
-- Quoted and structured-looking literals must have distinct typed keys.
CREATE TABLE condition_quoted_source AS SELECT $text$quote"){fields: "Utf8"}
next$text$::text AS payload;
SELECT analytics.convert_table('condition_quoted_source','condition_quoted');
DO $$ DECLARE p jsonb; BEGIN
 p:=analytics.profile_query($q$SELECT count(*) AS n FROM condition_quoted WHERE payload LIKE '%"missing"%' OR payload LIKE '%"also missing"%'$q$);
 ASSERT (p->'rows'->0->>'n')::bigint=0;
 p:=analytics.profile_query($q$SELECT count(*) AS n FROM condition_quoted WHERE payload LIKE '%"missing"%' OR payload LIKE '%"also missing"%'$q$);
 ASSERT (p->'condition_cache'->>'hits')::bigint>0;
 p:=analytics.profile_query($q$SELECT count(*) AS n FROM condition_quoted WHERE payload LIKE '%"missing"%' OR payload LIKE '%"Utf8"%'$q$);
 ASSERT (p->'rows'->0->>'n')::bigint=1;
 ASSERT (p->'condition_cache'->>'hits')::bigint=0;
END $$;
ROLLBACK;
