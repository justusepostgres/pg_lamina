\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE encoding_heap(i integer, "signed.value" bigint, s smallint);
INSERT INTO encoding_heap SELECT i,
    CASE i%4 WHEN 0 THEN NULL WHEN 1 THEN '-9223372036854775808'::bigint
             WHEN 2 THEN '9223372036854775807'::bigint ELSE -1 END,
    CASE i%3 WHEN 0 THEN NULL WHEN 1 THEN -32768 ELSE 32767 END
FROM generate_series(1,131073) AS i;
SET LOCAL analytics.integer_encodings='{"signed.value":"delta","s":"plain"}';
SELECT analytics.convert_table('encoding_heap','encoded_integers');
SET LOCAL analytics.encoded_counts=on;
DO $$
DECLARE actual jsonb;
BEGIN
    actual := analytics.profile_query($q$
        SELECT count(*) AS n,count("signed.value") AS present,
               min("signed.value") AS lo,max("signed.value") AS hi,
               min(s) AS small_lo,max(s) AS small_hi FROM encoded_integers$q$)->'rows';
    IF actual IS DISTINCT FROM '[{"n":131073,"present":98305,"lo":-9223372036854775808,"hi":9223372036854775807,"small_lo":-32768,"small_hi":32767}]'::jsonb THEN
        RAISE EXCEPTION 'unexpected integer encoding result: %',actual;
    END IF;
    actual := analytics.profile_query($q$
        SELECT i,"signed.value" AS v FROM encoded_integers WHERE i>=131069 ORDER BY i$q$)->'rows';
    IF actual->0->>'v' IS DISTINCT FROM '-9223372036854775808' OR actual->1->>'v' IS DISTINCT FROM '9223372036854775807'
       OR actual->2->>'v' IS DISTINCT FROM '-1' OR actual->3->>'v' IS NOT NULL OR actual->4->>'v' IS DISTINCT FROM '-9223372036854775808'
       OR jsonb_array_length(actual) <> 5 THEN
        RAISE EXCEPTION 'incorrect values around segment boundary: %',actual;
    END IF;
END $$;
CREATE TABLE encoding_invalid(i integer,s text);
DO $$
DECLARE setting text; rejected boolean;
BEGIN
    FOREACH setting IN ARRAY ARRAY['[]','null','{"missing":"plain"}','{"s":"delta"}','{"i":"unknown"}','{"i":7}'] LOOP
        PERFORM set_config('analytics.integer_encodings',setting,true);
        rejected:=false;
        BEGIN
            PERFORM analytics.convert_table('encoding_invalid','bad_encoding');
        EXCEPTION WHEN OTHERS THEN rejected:=true;
        END;
        IF NOT rejected OR to_regclass('encoding_invalid') IS NULL OR EXISTS(SELECT FROM analytics.tables WHERE name='bad_encoding') THEN
            RAISE EXCEPTION 'invalid integer encoding accepted or partially converted: %',setting;
        END IF;
    END LOOP;
END $$;
ROLLBACK;
