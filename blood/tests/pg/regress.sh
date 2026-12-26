#!/bin/bash
# What a comparison with the reference can't show: mostly things that need several sessions
# or users: regress.sh NAME [CASE...], with the cluster installed. Restarts it with the query server.
cd "$(dirname "$0")/../.."
N=$1; shift; bad=0
psql() { tests/pg/cluster.sh psql "$N" -v VERBOSITY=terse -Atq "$@" 2>&1; }
sql() { local a=(); for s in "$@"; do a+=(-c "$s"); done; psql -d regress -c "SET client_min_messages = warning" "${a[@]}"; }

# same WHAT EXPECTED GOT
same() { if [ "$3" = "$2" ]; then echo "ok   $1"; else echo "FAIL $1: expected '$2', got '${3:0:300}'"; bad=1; fi; }
# has WHAT PART GOT
has() { if [[ $3 == *"$2"* ]]; then echo "ok   $1"; else echo "FAIL $1: expected '$2' in '${3:0:300}'"; bad=1; fi; }

# until_true SECONDS SQL: wait until the statement returns t
until_true() { for _ in $(seq $(($1 * 10))); do [ "$(sql "$2")" = t ] && return; sleep 0.1; done; }

# lose_part SQL: remove the files of the part whose name the query returns, and nothing else if it returns none
lose_part() { local name; name=$(sql "$1"); if [[ $name =~ ^pg_lamina/[0-9]+/[^[:space:]]+$ ]]; then rm -r "$(sql "SHOW data_directory")/$name"; else echo "FAIL no part to lose: '${name:0:200}'"; bad=1; fi; }

# Code of the owner of a heap runs with the owner's rights, whoever brings the table up to date.
case_owner() {
  sql "CREATE TABLE seen (who text, what text); GRANT INSERT ON seen TO PUBLIC" \
    "CREATE FUNCTION spy(what text, value int) RETURNS int LANGUAGE plpgsql AS 'BEGIN INSERT INTO public.seen VALUES (current_user, what); RETURN value; END'" \
    "CREATE FUNCTION calm(what text, value int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS 'BEGIN RETURN public.spy(what, value); END'" \
    "CREATE TABLE h (id int, t text); INSERT INTO h SELECT g, 'a' FROM generate_series(1, 100) g; ALTER TABLE h OWNER TO regress_owner" \
    "CREATE TABLE more (id int, t text); INSERT INTO more VALUES (101, 'b'); SELECT lamina.convert_table('h', 'l')" \
    "SELECT lamina.append_table('more', 'l')" > /dev/null
  sql "SET ROLE regress_owner" "ALTER TABLE h ADD n int, ADD m int NOT NULL DEFAULT 5" \
    "ALTER TABLE h ALTER n SET DEFAULT spy('default', 3)" > /dev/null
  until_true 10 "SELECT NOT needs_rebuild FROM lamina.sync_state"
  same "a default runs as the owner of the heap" "regress_owner|default" "$(sql "SELECT DISTINCT * FROM seen WHERE what = 'default'")"
  same "appended rows get the default" '{"m": 5, "n": 3, "t": "b", "id": 101}' "$(sql "SELECT lamina.query('SELECT id, m, n, t FROM l WHERE id > 100')")"
  # The planner computes constant parts of the expressions of an index.
  sql "TRUNCATE seen" "SET ROLE regress_owner" "CREATE INDEX ON h ((id + calm('index', 1)))" "RESET ROLE" "TRUNCATE seen" \
    "SELECT lamina.compact_table('l')" > /dev/null
  sql "SET ROLE regress_owner" "UPDATE h SET t = 'c' WHERE id = 1" > /dev/null
  until_true 10 "SELECT NOT needs_rebuild FROM lamina.sync_state"
  same "nobody else computes the expressions of an index" "" "$(sql "SELECT DISTINCT who FROM seen WHERE what = 'index' AND who <> 'regress_owner'")"
  sql "TRUNCATE seen" "CREATE TABLE f (id int, t text); INSERT INTO f VALUES (1, 'x'); ALTER TABLE f OWNER TO regress_owner" "ALTER TABLE f ENABLE ROW LEVEL SECURITY; ALTER TABLE f FORCE ROW LEVEL SECURITY" \
    "CREATE FUNCTION on_truncate() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM public.spy(''truncate'', 1); RETURN NULL; END'" \
    "CREATE TRIGGER t AFTER TRUNCATE ON f EXECUTE FUNCTION on_truncate()" "CREATE TABLE p AS SELECT * FROM f LIMIT 0; SELECT lamina.convert_table('p', 'lp')" > /dev/null
  same "policies that bind the owner hide no rows" 1 "$(sql "SELECT lamina.append_table('f', 'lp', 'truncate')")"
  same "triggers of a heap that is emptied run as its owner" "regress_owner" "$(sql "SELECT DISTINCT who FROM seen")"
}

# The code of an owner can bring another table up to date, for which we become its owner too.
case_nested_owner() {
  sql "CREATE TABLE h (id int); INSERT INTO h VALUES (1); CREATE TABLE more (id int); INSERT INTO more VALUES (2); CREATE TABLE h2 (id int); INSERT INTO h2 VALUES (1)" \
    "ALTER TABLE h OWNER TO regress_owner; ALTER TABLE h2 OWNER TO regress_owner" \
    "SELECT lamina.convert_table('h', 'l'); SELECT lamina.append_table('more', 'l'); SELECT lamina.convert_table('h2', 'l2')" \
    "CREATE FUNCTION compact(t text) RETURNS int LANGUAGE sql SECURITY DEFINER AS 'SELECT lamina.compact_table(t)::int'" \
    "SET ROLE regress_owner" "CREATE FUNCTION works() RETURNS int LANGUAGE plpgsql AS 'BEGIN INSERT INTO public.h2 VALUES (2); RETURN public.compact(''l2''); END'" \
    "CREATE FUNCTION fails() RETURNS int LANGUAGE plpgsql AS 'BEGIN BEGIN PERFORM public.compact(''l2''); PERFORM public.compact(''nothing''); EXCEPTION WHEN OTHERS THEN RETURN 7; END; END'" > /dev/null
  local f got state="SELECT current_user, current_setting('search_path')"
  for f in works fails; do
    got=$(sql BEGIN "ALTER TABLE h ADD $f int; ALTER TABLE h ALTER $f SET DEFAULT $f()" "SELECT lamina.compact_table('l')" "$state" COMMIT "$state" "CREATE TEMP TABLE mine (id int); SELECT 'made'")
    same "$f: the session is itself again" "2 postgres|\"\$user\", public postgres|\"\$user\", public made" "$(xargs -d '\n' <<< "$got")"
  done
  same "the defaults were computed" '{"fails": 7, "works": 2}' "$(sql "SELECT lamina.query('SELECT works, fails FROM l WHERE id = 2')")"
}

# Values that leave their type are errors, never traps.
case_overflow() {
  sql "CREATE TABLE h (id int, d date, t timestamp, i bigint)" "INSERT INTO h VALUES (1, '5874867-12-31', '294206-12-31', 9223372036854775807), (2, '2020-01-31', '2020-01-31', 1), (3, NULL, NULL, NULL)" \
    "SELECT lamina.convert_table('h', 'l')" > /dev/null
  local q w
  while IFS='|' read -r w q; do has "$q" "$w" "$(sql "SET statement_timeout = '3s'; SET lamina.sql_dialect = postgres" "SELECT lamina.query(\$q\$SELECT $q\$q\$)")"; done <<'Q'
timestamp out of range|CAST(d AS timestamp) FROM l
timestamp out of range|d + INTERVAL '1 hour' FROM l
timestamp out of range|t + i FROM l
timestamp out of range|t + INTERVAL '300000 years' FROM l
timestamp out of range|extract(year FROM d) FROM l
date out of range|d + i FROM l
date out of range|d - i FROM l
date out of range|d + INTERVAL '999999999 years' FROM l
date out of range|i::date FROM l
interval out of range|t - (TIMESTAMP '2020-01-01' - INTERVAL '290000 years') FROM l
invalid input syntax for type timestamp|TIMESTAMP '294247-01-10 05:00:00' FROM l
invalid input syntax for type date|DATE '999999999-01-01' FROM l
{"id": 1}|id FROM l ORDER BY id LIMIT 9223372036854775807
{"c": 3}|count(*) OVER (ORDER BY t RANGE BETWEEN INTERVAL '300000 years' PRECEDING AND INTERVAL '300000 years' FOLLOWING) + 1 AS c FROM l
Q
  while IFS='|' read -r w q; do has "$q" "$w" "$(sql "SET statement_timeout = '3s'; SET lamina.sql_dialect = clickhouse" "SELECT lamina.query(\$q\$SELECT $q\$q\$)")"; done <<'Q'
{"x": null}|toDateTime(d) AS x FROM l
date out of range|addMonths(d, i) FROM l
timestamp out of range|addWeeks(t, i) FROM l
Q
  same "the server still answers" '{"c": 3}' "$(sql "SET statement_timeout = '3s'; SELECT lamina.query('SELECT count(*) AS c FROM l')")"
}

# within MS WHAT EXPECTED SQL...: the last answer, if it comes in time
within() { local t=$(date +%s%N) ms=$1 what=$2 want=$3 got; shift 3; got=$(sql "$@"); t=$((($(date +%s%N) - t) / 1000000))
  if [ $t -lt $ms ]; then has "$what ($t ms)" "$want" "$got"; else echo "FAIL $what took $t ms: ${got:0:300}"; bad=1; fi; }

# A query server that does not answer holds nobody up for long.
case_silent_server() {
  sql "CREATE TABLE h AS SELECT g AS id FROM generate_series(1, 1000) g; SELECT lamina.convert_table('h', 'l'); SELECT lamina.query('SELECT count(*) AS c FROM l')" > /dev/null
  local pid; pid=$(sql "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_lamina native engine'")
  kill -STOP "$pid"
  within 2000 "a query stops at its time limit" "statement timeout" "SET statement_timeout = 500; SELECT lamina.query('SELECT count(*) AS c FROM l')"
  within 4000 "a compaction does not wait for the server" 1000 "SET statement_timeout = 3000; SELECT lamina.compact_table('l')"
  within 4000 "nor does undoing one" ROLLBACK "\\set QUIET off" "BEGIN" "SELECT lamina.compact_table('l')" "ROLLBACK"
  kill -CONT "$pid"
  within 2000 "it answers again" '{"c": 1000}' "SELECT lamina.query('SELECT count(*) AS c FROM l')"
}

# When the launcher starts again, it removes what dead processes left behind, and only that.
case_recovery() {
  local dir dead; dir=$(sql "SHOW data_directory")/pg_lamina/$(sql "SELECT oid FROM pg_database WHERE datname = current_database()")/_tmp
  sql "CREATE TABLE h AS SELECT g AS id, md5(g::text) AS t FROM generate_series(1, 3000000) g" > /dev/null
  sql "SELECT lamina.convert_table_sorted('h', 'l', ARRAY['t'])" > build/convert.txt &
  local job=$!
  until_true 20 "SELECT EXISTS (SELECT FROM pg_ls_dir('$dir', true, false) n WHERE n LIKE 't%')" > /dev/null
  local pid; pid=$(sql "SELECT pid FROM pg_stat_activity WHERE query LIKE 'SELECT lamina.convert_table_sorted%'")
  kill -STOP "$pid"
  # Names of both kinds, from a process that is gone.
  true & dead=$!; wait $dead; mkdir "$dir/t99_${dead}_1798243200000000000_0" "$dir/t99_p1_$dead"
  same "the convert is still at it" 1 "$(ls "$dir" | grep -vc '^t99_')"
  sql "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE backend_type LIKE 'pg_lamina reconciler launcher%'" > /dev/null
  until_true 20 "SELECT NOT EXISTS (SELECT FROM pg_ls_dir('$dir', true, false) n WHERE n LIKE 't99%')" > /dev/null
  same "what a dead process left is gone" "" "$(ls "$dir" 2> /dev/null | grep '^t99_')"
  kill -CONT "$pid"; wait $job
  same "a convert keeps its files" 3000000 "$(cat build/convert.txt; rm build/convert.txt)"
}

# A projection whose query does not suit the table any more does not keep the table from being brought up to date.
case_projection() {
  sql "CREATE TABLE h AS SELECT g AS id, g % 10 AS k, g AS x, g::bigint AS y FROM generate_series(1, 1000) g; ALTER TABLE h ADD PRIMARY KEY (id)" \
    "SELECT lamina.convert_table('h', 'l')" "SELECT lamina.create_projection('l', 'total', 'SELECT k, sum(x) AS s FROM l GROUP BY k')" \
    "SELECT lamina.create_projection('l', 'large', 'SELECT k, sum(y) AS s FROM l GROUP BY k')" \
    "SELECT lamina.create_projection('l', 'counts', 'SELECT k, count(*) AS c FROM l GROUP BY k')" > /dev/null
  local states="SELECT string_agg(name || ' ' || status, ', ' ORDER BY id) FROM lamina.projections"
  same "all fit at first" "total ready, large ready, counts ready" "$(sql "$states")"
  # The sum does not fit into a number any more.
  sql "INSERT INTO h VALUES (1001, 1, 1, 9223372036854775807)" "SELECT lamina.reconcile_table('l')" > /dev/null
  same "new rows can be brought in that a query fails on" "total ready, large stale, counts ready" "$(sql "$states")"
  same "the one that failed is not used" '{"k": 2, "s": 49700}' "$(sql "SELECT lamina.query('SELECT k, sum(y) AS s FROM l WHERE k = 2 GROUP BY k')")"
  sql "DELETE FROM h WHERE id = 1001" "SELECT lamina.reconcile_table('l')" > /dev/null
  same "without these rows it is good again" "total ready, large ready, counts ready" "$(sql "$states")"
  sql "ALTER TABLE h ALTER x TYPE text" > /dev/null
  has "a changed column can be brought in" 1000 "$(sql "SELECT lamina.reconcile_table('l')")"
  same "the projection over it is invalid" "total invalid, large ready, counts ready" "$(sql "$states")"
  same "the table has the new type" '{"x": "7"}' "$(sql "SELECT lamina.query('SELECT x FROM l WHERE id = 7')")"
  same "the others still answer" '{"c": 100, "k": 1}' "$(sql "SELECT lamina.query('SELECT k, count(*) AS c FROM l WHERE k = 1 GROUP BY k')")"
}

# A projection that needs more memory than the session allows waits for a better time.
case_projection_memory() {
  sql "CREATE TABLE h AS SELECT g AS id, 1 AS x FROM generate_series(1, 300000) g" "SELECT lamina.convert_table('h', 'l')" \
    "SELECT lamina.create_projection('l', 'many', 'SELECT id, sum(x) AS s FROM l GROUP BY id')" > /dev/null
  local state="SELECT status FROM lamina.projections" used="SELECT p->>'projection_used', p->'rows' FROM lamina.profile_query('SELECT id, sum(x) AS s FROM l WHERE id = 7 GROUP BY id') p"
  same "it answers at first" 'many|[{"s": 1, "id": 7}]' "$(sql "$used")"
  # In one transaction, so that the reconciler does not come first.
  has "the table can be compacted all the same" "299999" "$(sql BEGIN "UPDATE h SET x = 5 WHERE id = 7; DELETE FROM h WHERE id = 8" "SET LOCAL lamina.generic_max_memory_mb = 1" "SELECT lamina.compact_table('l')" COMMIT)"
  same "the projection waits" stale "$(sql "$state")"
  same "and is not used" '|[{"s": 5, "id": 7}]' "$(sql "$used")"
  same "nor by a foreign scan" 5 "$(sql "SELECT x FROM l WHERE id = 7")"
  sql "SELECT lamina.compact_table('l')" > /dev/null
  same "the next compaction makes it" 'ready many|[{"s": 5, "id": 7}]' "$(sql "$state") $(sql "$used")"
  # Its own files are gone, and new rows have to be added to them.
  lose_part "SELECT rel_path FROM lamina.projection_parts LIMIT 1"
  sql "INSERT INTO h VALUES (300001, 1)" > /dev/null
  has "missing files of it do not stop new rows" "300000" "$(sql "SELECT lamina.reconcile_table('l')")"
  same "it waits then too" stale "$(sql "$state")"
  has "a refresh makes it" "300000" "$(sql "SELECT lamina.refresh_projection('l', 'many')")"
  has "and a time limit still ends the statement" "statement timeout" "$(sql "SET statement_timeout = 30" "SELECT lamina.compact_table('l')")"
  same "which changes nothing" ready "$(sql "$state")"
}

# A partition can go while a rebuild waits, which then brings the projections up to date.
case_stale_partition() {
  sql "CREATE TABLE h AS SELECT g AS id, g % 4 AS p FROM generate_series(1, 1000) g; SELECT lamina.convert_table('h', 'l'); SELECT lamina.set_partition_by('l', 'p')" \
    "SELECT lamina.create_projection('l', 'counts', 'SELECT p, count(*) AS c FROM l GROUP BY p')" > /dev/null
  local states="SELECT string_agg(name || ' ' || status, ', ' ORDER BY id) FROM lamina.projections"
  # In one transaction, so that the reconciler does not come first.
  same "a partition goes and the projections still wait" "250 {\"c\": 750} counts stale, sums stale" "$(sql BEGIN "ALTER TABLE h ADD n int DEFAULT 5" "UPDATE h SET n = 6 WHERE id = 1" \
    "DO \$\$ BEGIN PERFORM lamina.create_projection('l', 'sums', 'SELECT p, sum(n) AS s FROM l GROUP BY p'); END \$\$" \
    "SELECT lamina.drop_partition('l', '1')" "SELECT lamina.query('SELECT count(*) AS c FROM l')" "$states" COMMIT | xargs -d '\n')"
  sql "SELECT lamina.reconcile_table('l')" > /dev/null
  same "the rebuild makes them" "counts ready, sums ready" "$(sql "$states")"
  same "with the new column" '{"p": 1, "s": 1251}' "$(sql "SELECT lamina.query('SELECT p, sum(n) AS s FROM l WHERE p = 1 GROUP BY p')")"
}

# A transaction that keeps its snapshot can outlive the files that it shows.
case_old_snapshot() {
  sql "CREATE TABLE h AS SELECT g AS id FROM generate_series(1, 1000) g; SELECT lamina.convert_table('h', 'l')" > /dev/null
  local other="\\! tests/pg/cluster.sh psql $N -d regress -Atqc \"DELETE FROM h WHERE id = 1\" -c \"SELECT lamina.compact_table('l')\"" got
  got=$(psql -d regress -v VERBOSITY=verbose -c "BEGIN ISOLATION LEVEL REPEATABLE READ" -c "SELECT count(*) FROM l" -c "$other" -c "SELECT count(*) FROM l" -c "ROLLBACK" -c "SELECT count(*) FROM l")
  same "it reads at first, and a new one reads too" "1000 999 999" "$(grep '^[0-9]*$' <<< "$got" | xargs)"
  has "in between it fails as other conflicts do" "40001: could not serialize access" "$got"
  # Files that are really missing are another matter.
  lose_part "SELECT rel_path FROM lamina.parts"
  has "missing files are told apart" "missing Format v2 part data" "$(sql "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM l")"
}

# More text in a few rows than PostgreSQL has room for in one buffer.
case_wide_rows() {
  local rows="SELECT g AS id, repeat(md5(g::text), 570) AS t FROM generate_series" total="SELECT lamina.query('SELECT count(*) AS c, sum(length(t)) AS s FROM l')"
  sql "CREATE TABLE h AS $rows(1, 70000) g; ALTER TABLE h ADD PRIMARY KEY (id); CREATE TABLE more AS $rows(70001, 140000) g" > /dev/null
  same "a heap can be converted" 70000 "$(sql "SELECT lamina.convert_table('h', 'l')")"
  same "all of it is there" '{"c": 70000, "s": 1276800000}' "$(sql "$total")"
  same "a foreign scan has all of it" "70000|1276800000" "$(sql "SELECT count(*), sum(length(t)) FROM l")"
  same "another can be appended" 70000 "$(sql "SELECT lamina.append_table('more', 'l')")"
  sql "INSERT INTO h $rows(140001, 145000) g" > /dev/null
  has "rows from a trigger can be brought in" 145000 "$(sql "SELECT lamina.reconcile_table('l')")"
  same "all of them are there" '{"c": 145000, "s": 2644800000}' "$(sql "$total")"
  sql "ALTER TABLE h ALTER t TYPE varchar(20000)" > /dev/null
  has "their type can change" 145000 "$(sql "SELECT lamina.reconcile_table('l')")"
  same "and they stay the same" '{"c": 145000, "s": 2644800000}' "$(sql "$total")"
}

# Row-level security of the heap binds those who read the table too.
case_row_security() {
  sql "DROP ROLE IF EXISTS regress_reader" "CREATE ROLE regress_reader" "GRANT CREATE ON SCHEMA public TO regress_reader; GRANT USAGE ON FOREIGN SERVER lamina_server TO regress_reader" \
    "CREATE TABLE h AS SELECT g AS id FROM generate_series(1, 10) g; ALTER TABLE h OWNER TO regress_owner; GRANT SELECT ON h TO regress_reader" \
    "GRANT USAGE ON FOREIGN SERVER lamina_server TO regress_owner; GRANT CREATE ON SCHEMA public TO regress_owner" \
    "SELECT lamina.convert_table('h', 'l')" > /dev/null
  local table="FOREIGN TABLE %s (id int) SERVER lamina_server OPTIONS (table_name 'l')" denied="row-level security applies"
  local reads="SET ROLE regress_reader; SELECT count(*) FROM"
  sql "SET ROLE regress_reader; CREATE ${table/\%s/theirs}" "SET ROLE regress_owner; CREATE ${table/\%s/own}; GRANT SELECT ON own TO regress_reader" \
    "CREATE VIEW own_view AS SELECT * FROM own; GRANT SELECT ON own_view TO regress_reader" > /dev/null
  same "without policies the right to SELECT is enough" 10 "$(sql "$reads theirs")"
  sql "ALTER TABLE h ENABLE ROW LEVEL SECURITY; CREATE POLICY few ON h FOR SELECT USING (id <= 3)" > /dev/null
  same "the policy hides rows of the heap" 3 "$(sql "$reads h")"
  has "a foreign table does not get around it" "$denied" "$(sql "$reads theirs")"
  has "nor does a new one" "$denied" "$(sql "SET ROLE regress_reader; CREATE ${table/\%s/another}")"
  has "nor does reading it as somebody else" "$denied" "$(sql "SELECT count(*) FROM theirs")"
  same "the owner of the heap is not bound" 10 "$(sql "SET ROLE regress_owner; SELECT count(*) FROM own")"
  same "and can let others read, as with a view" "10 10" "$(sql "$reads own") $(sql "$reads own_view")"
  sql "ALTER TABLE h FORCE ROW LEVEL SECURITY" > /dev/null
  has "unless the policies are for the owner too" "$denied" "$(sql "$reads own_view")"
  sql "ALTER ROLE regress_reader BYPASSRLS" > /dev/null
  same "nor is who may bypass them" 10 "$(sql "$reads theirs")"
  sql "DROP OWNED BY regress_reader CASCADE; DROP ROLE regress_reader" > /dev/null
}

# Text in other encodings would come back changed, so all ways in are closed there.
case_encoding() {
  local encoding refused="needs a database with the encoding UTF8, not"
  for encoding in LATIN1 SQL_ASCII; do
    psql -d postgres -c "SET client_min_messages = error" -c "DROP DATABASE IF EXISTS regress_other" -c "CREATE DATABASE regress_other ENCODING $encoding LOCALE 'C' TEMPLATE template0" > /dev/null
    other() { psql -d regress_other -c "SET client_encoding = '$([ $encoding = LATIN1 ] && echo UTF8 || echo SQL_ASCII)'; SET client_min_messages = warning" -c "$1"; }
    other "CREATE EXTENSION pg_lamina; CREATE TABLE h AS SELECT 1 AS id, 'café'::text AS t" > /dev/null
    has "$encoding: converting" "$refused $encoding" "$(other "SELECT lamina.convert_table('h', 'l')")"
    has "$encoding: appending" "$refused $encoding" "$(other "SELECT lamina.append_table('h', 'l')")"
    has "$encoding: ingesting" "$refused $encoding" "$(other "SELECT lamina.ingest_parquet('/nowhere.parquet', 'l')")"
    has "$encoding: querying" "$refused $encoding" "$(other "SELECT lamina.query('SELECT 1 AS x')")"
    has "$encoding: a foreign table" "$refused $encoding" "$(other "CREATE FOREIGN TABLE f (t text) SERVER lamina_server OPTIONS (table_name 'l'); SELECT * FROM f")"
    same "$encoding: the heap works as before" 2 "$(other "INSERT INTO h VALUES (2, 'x'); SELECT count(*) FROM h")"
  done
  psql -d postgres -c "DROP DATABASE regress_other" > /dev/null
}

all="owner nested_owner overflow silent_server recovery projection projection_memory stale_partition old_snapshot wide_rows row_security encoding"
tests/pg/cluster.sh stop "$N" > /dev/null 2>&1
tests/pg/cluster.sh start "$N" -c shared_preload_libraries=pg_lamina -c lamina.reconcile_interval_ms=200 > /dev/null || exit 1
for c in ${*:-$all}; do
  echo "== $c"
  psql -d postgres -c "SET client_min_messages = error" -c "DROP DATABASE IF EXISTS regress WITH (FORCE)" -c "DROP ROLE IF EXISTS regress_owner" -c "CREATE ROLE regress_owner" -c "CREATE DATABASE regress"
  sql "CREATE EXTENSION pg_lamina; GRANT CREATE ON SCHEMA public TO regress_owner"
  "case_$c"
done
psql -d postgres -c "DROP DATABASE regress WITH (FORCE)" -c "DROP ROLE regress_owner"
exit $bad
