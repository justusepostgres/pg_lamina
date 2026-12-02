\set ON_ERROR_STOP on
BEGIN;
CREATE TABLE byte_length_input(id integer, s text, padded char(5));
INSERT INTO byte_length_input VALUES
    (1,NULL,NULL), (2,'',''), (3,'東京','abc'), (4,' ','é');
SET LOCAL analytics.byte_length_columns='{"s":"s_bytes","padded":"padded_bytes"}';
SELECT analytics.convert_table_sorted('byte_length_input','byte_lengths',ARRAY['id']);
DO $$
DECLARE actual jsonb;
BEGIN
    actual := analytics.profile_query($q$
        SELECT id, coalesce(octet_length(s),-1) AS n, coalesce(s_bytes,-1) AS stored,
               coalesce(octet_length(padded),-1) AS p, coalesce(padded_bytes,-1) AS stored_p,
               coalesce(s='',false) AS empty, coalesce(''<>s,false) AS nonempty
        FROM byte_lengths ORDER BY id$q$)->'rows';
    IF actual IS DISTINCT FROM '[
        {"id":1,"n":-1,"stored":-1,"p":-1,"stored_p":-1,"empty":false,"nonempty":false},
        {"id":2,"n":0,"stored":0,"p":0,"stored_p":0,"empty":true,"nonempty":false},
        {"id":3,"n":6,"stored":6,"p":3,"stored_p":3,"empty":false,"nonempty":true},
        {"id":4,"n":1,"stored":1,"p":2,"stored_p":2,"empty":false,"nonempty":true}
    ]'::jsonb THEN RAISE EXCEPTION 'incorrect stored lengths: %',actual; END IF;
    actual := analytics.profile_query($q$
        SELECT count(*) AS n, sum(octet_length(s)) AS bytes FROM byte_lengths WHERE s<>''$q$)->'rows';
    IF actual IS DISTINCT FROM '[{"n":2,"bytes":7}]'::jsonb THEN
        RAISE EXCEPTION 'incorrect filtered lengths: %',actual;
    END IF;
    actual := analytics.profile_query($q$
        SELECT sum(octet_length(h.s)) AS bytes FROM byte_lengths h WHERE h.s<>''$q$)->'rows';
    IF actual IS DISTINCT FROM '[{"bytes":7}]'::jsonb THEN
        RAISE EXCEPTION 'incorrect qualified length: %',actual;
    END IF;
    actual := analytics.profile_query($q$
        SELECT min(h.s) AS smallest, sum(octet_length(h.s)) AS bytes
        FROM (SELECT padded AS s, s_bytes FROM byte_lengths) h WHERE h.s<>''$q$)->'rows';
    IF actual IS DISTINCT FROM '[{"smallest":"abc","bytes":5}]'::jsonb THEN
        RAISE EXCEPTION 'incorrect derived column binding: %',actual;
    END IF;
END $$;
RESET analytics.byte_length_columns;
CREATE TABLE length_control(s text, s_bytes integer);
INSERT INTO length_control VALUES ('東京',0);
SELECT analytics.convert_table('length_control','length_control');
DO $$
BEGIN
    IF analytics.profile_query('SELECT octet_length(s) AS n FROM length_control')->'rows'
        IS DISTINCT FROM '[{"n":6}]'::jsonb THEN RAISE EXCEPTION 'unrelated column used for length'; END IF;
END $$;
ROLLBACK;
