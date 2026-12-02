\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE regex_heap(id integer, "source text" text);
INSERT INTO regex_heap VALUES(1,NULL),(2,''),(3,'no-match'),(4,E'http://www.example.com/path\nnext'),(5,'https://δοκιμή/π'),(6,$v$x'\x$v$);
CREATE TEMP TABLE regex_expected AS
SELECT id, regexp_replace("source text",'(?s)^https?://(?:www[.])?([^/]+)/.*$',E'\\1') AS domain,
       regexp_replace("source text",$p$x'$p$,$r$'test\&$r$) AS "other.key"
FROM regex_heap;
SELECT set_config('analytics.regexp_replace_columns',jsonb_build_object(
    'domain',jsonb_build_array('source text','(?s)^https?://(?:www[.])?([^/]+)/.*$',E'\\1'),
    'other.key',jsonb_build_array('source text',$p$x'$p$,$r$'test\&$r$))::text,true);
SET LOCAL analytics.byte_length_columns='{"domain":"domain_bytes"}';
SET LOCAL analytics.frequency_column='domain';
ALTER TABLE regex_heap ADD COLUMN "empty key" smallint;
SET LOCAL analytics.integer_frequency_columns='["empty key","id"]';
SELECT analytics.convert_table_sorted('regex_heap','projected',ARRAY['domain','id']);
DO $$
DECLARE actual jsonb; expected jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_strip_nulls(to_jsonb(x)) ORDER BY id) INTO expected FROM
       (SELECT *,octet_length(domain) AS domain_bytes FROM regex_expected) x;
    actual:=analytics.profile_query('SELECT id,domain,"other.key",domain_bytes FROM projected ORDER BY id')->'rows';
    ASSERT actual IS NOT DISTINCT FROM expected, actual::text;
    ASSERT to_regclass('regex_heap') IS NULL;
    SET LOCAL analytics.frequency_summary=on;
    actual:=analytics.profile_query('SELECT count(*) AS n FROM projected WHERE id=4');
    ASSERT actual->'rows'='[{"n":1}]'::jsonb AND actual#>>'{exact_top_count,strategy}'='integer_frequency_filtered_count',actual::text;
END $$;
RESET analytics.byte_length_columns;
RESET analytics.frequency_column;
RESET analytics.integer_frequency_columns;
CREATE TABLE invalid_regex(i integer,t text);
DO $$
DECLARE setting text; rejected boolean;
BEGIN
    FOREACH setting IN ARRAY ARRAY['{"o":["t","[","x"]}','{"o":["t","x"]}','{"t":["t","a","b"]}','{"o":["i","a","b"]}','{"o":["missing","a","b"]}'] LOOP
        PERFORM set_config('analytics.regexp_replace_columns',setting,true);
        rejected:=false;
        BEGIN
            PERFORM analytics.convert_table('invalid_regex','bad_projection');
        EXCEPTION WHEN OTHERS THEN rejected:=true;
        END;
        ASSERT rejected AND to_regclass('invalid_regex') IS NOT NULL AND NOT EXISTS(SELECT FROM analytics.tables WHERE name='bad_projection');
    END LOOP;
END $$;
SET LOCAL analytics.regexp_replace_columns='{"derived":["t","a","b"]}';
SELECT analytics.convert_table('invalid_regex','empty_projection');
DO $$ BEGIN
    ASSERT analytics.profile_query('SELECT count(derived) AS n FROM empty_projection')->'rows'='[{"n":0}]'::jsonb;
END $$;
ROLLBACK;
