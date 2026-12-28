#!/bin/bash
# What a bug in the engine does to other sessions: builds the extension in build/trap with a trap in the query server, and
# checks that a query that runs into it ends with an error and that the server starts again. Exits 1 on a failure.
#   trap.sh
cd "$(dirname "$0")/../.."
W=build/trap; bad=0
rm -rf $W; mkdir -p $W
cp -r src ext package.* Makefile $W/
mkdir $W/tests; cp -r tests/pg $W/tests/
# Every query with this memory limit fails, in the server and in the backend.
sed -i 's/^fn run(q: .*{$/&\n    assert o.max_memory_mb != 4321/' $W/src/engine/engine.blood
grep -q 4321 $W/src/engine/engine.blood || { echo "FAIL the place for the trap is gone"; exit 1; }
cd $W || exit 1
make > make.txt 2>&1 || { tail -20 make.txt; exit 1; }
tests/pg/cluster.sh install blood
tests/pg/cluster.sh start blood -c shared_preload_libraries=pg_lamina > /dev/null
trap 'tests/pg/cluster.sh stop blood immediate > /dev/null' EXIT
sql() { tests/pg/cluster.sh psql blood -Atq "$@" 2>&1; }
same() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1"; echo "  expected: $2"; echo "  got:      ${3:0:300}"; bad=1; fi; }
engine() { sql -c "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_lamina native engine'"; }
sql -c "CREATE EXTENSION pg_lamina" -c "CREATE TABLE h AS SELECT g AS id, g % 40 AS k FROM generate_series(1, 300000) g" -c "SELECT lamina.convert_table('h', 'l')" > /dev/null
same "the server answers" '{"c": 300000}' "$(sql -c "SELECT lamina.query('SELECT count(*) AS c FROM l')")"
before=$(engine)
# Another session is in the middle of a query, and must get its answer all the same.
sql -c "SELECT lamina.query('SELECT count(*) AS c FROM l AS a JOIN l AS b ON a.k = b.k')" > other.txt &
sleep 0.5
t=$(date +%s%N)
got=$(sql -c "SET statement_timeout = '20s'" -c "SET lamina.generic_max_memory_mb = 4321" -c "SELECT lamina.query('SELECT count(*) AS c FROM l')")
echo "     the query that failed took $((($(date +%s%N) - t) / 1000000)) ms: $got"
case $got in *ERROR*timeout*) same "its session gets an error" "an error at once" "$got";; *ERROR*) echo "ok   its session gets an error";; *) same "its session gets an error" "an error" "$got";; esac
same "others go on" '{"c": 300000}' "$(sql -c "SET statement_timeout = '5s'" -c "SELECT lamina.query('SELECT count(*) AS c FROM l')")"
same "tables can be compacted" 300000 "$(sql -c "SET statement_timeout = '5s'" -c "SELECT lamina.compact_table('l')")"
wait
same "a query that ran at the time is answered" '{"c": 2250000000}' "$(cat other.txt)"
for _ in $(seq 50); do after=$(engine); [ -n "$after" ] && [ "$after" != "$before" ] && break; sleep 0.1; done
same "a new server is there" yes "$([ -n "$after" ] && [ "$after" != "$before" ] && echo yes)"
same "the cluster did not restart" 0 "$(grep -c 'terminating any other active server processes' build/pg/blood/log)"
exit $bad
