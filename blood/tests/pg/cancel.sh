#!/bin/bash
# Statements that are cancelled must stop soon, whoever runs them, and leave nothing behind.
#   cancel.sh NAME [PARQUET], with the cluster installed. Restarts it. PARQUET is a file that takes many seconds to read
#   in; without it that is left out. A step over a column of 100M rows can take seconds on a busy machine.
set -e
cd "$(dirname "$0")/../.."
N=$1; parquet=$2; bad=0
sql() { tests/pg/cluster.sh psql "$N" -d cancel -Atq "$@" 2>&1; }
now() { date +%s%N; }

# cancelled WHAT LIMIT_MS STATEMENT [MS]: the statement would take longer than MS
cancelled() {
  local t=$(now) out ms
  out=$(sql -c "SET statement_timeout = ${4:-250}" -c "$3" || true); ms=$((($(now) - t) / 1000000))
  if [[ $out == *"canceling statement due to statement timeout"* && $ms -lt $2 ]]; then echo "ok   $1 ($ms ms)"
  else echo "FAIL $1 ($ms ms): ${out:0:200}"; bad=1; fi
}

for preload in pg_lamina ""; do
  tests/pg/cluster.sh stop "$N" > /dev/null 2>&1 || true
  tests/pg/cluster.sh start "$N" -c shared_preload_libraries=$preload > /dev/null
  echo "== $([ -n "$preload" ] && echo with || echo without) the query server"
  tests/pg/cluster.sh psql "$N" -q -c "SET client_min_messages = error" -c "DROP DATABASE IF EXISTS cancel" -c "CREATE DATABASE cancel"
  sql -c "SET client_min_messages = error" -c "CREATE EXTENSION pg_lamina" \
    -c "CREATE TABLE h AS SELECT g AS id, g % 40 AS k, md5(g::text) AS t FROM generate_series(1, 300000) g" -c "SELECT lamina.convert_table('h', 'l')" \
    -c "CREATE TABLE big AS SELECT g AS id, md5(g::text) AS t, md5((g * 7)::text) AS u, md5((g * 3)::text) AS v FROM generate_series(1, 6000000) g" \
    -c "SELECT lamina.convert_table('big', 'lb')" > /dev/null
  join="SELECT count(*) AS c, sum(a.id) AS s FROM l a JOIN l b ON a.k = b.k JOIN l c ON a.k = c.k WHERE b.id < 20000 AND c.id < 20000"
  cancelled "join" 1000 "SELECT * FROM lamina.query('$join')"
  cancelled "join on one worker" 1000 "SET lamina.query_workers = 1; SELECT * FROM lamina.query('$join')"
  cancelled "grouping" 1000 "SELECT * FROM lamina.query('SELECT t, u, v, count(*) AS c FROM lb GROUP BY t, u, v ORDER BY c DESC, t LIMIT 3')"
  cancelled "convert" 1500 "SELECT lamina.convert_table_sorted('big', 'lb2', ARRAY['u', 'v'])"
  cancelled "compact" 1500 "SELECT lamina.compact_table('lb')"
  # No row passes, so the reader has nothing to hand over that would let it look up.
  nothing="FROM lb WHERE t LIKE '%no%such%' OR u LIKE '%no%such%' OR v LIKE '%no%such%'"
  cancelled "foreign scan" 500 "SET lamina.query_workers = 1; SELECT count(*) $nothing" 100
  if [ -n "$parquet" ]; then
    for ms in 250 3000 9000; do cancelled "ingest after $ms ms" $((ms + 5000)) "SELECT lamina.ingest_parquet('$parquet', 'p')" $ms; done
    cancelled "sorted ingest" 14000 "SELECT lamina.ingest_parquet('$parquet', 'p', ARRAY['CounterID', 'EventTime'])" 9000
    left=$(find "$(tests/pg/cluster.sh data "$N")/pg_lamina" -newer "$0" -path "*_tmp/*" | wc -l)
    if [ "$left" = 0 ]; then echo "ok   nothing left of them"; else echo "FAIL $left files left"; bad=1; fi
  fi
  # The same with a backend that is told to end.
  sql -c "SELECT * FROM lamina.query('$join')" > /dev/null & sleep 0.5
  t=$(now); sql -c "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE query LIKE '%lamina.query%' AND pid <> pg_backend_pid()" > /dev/null; ms=$((($(now) - t) / 1000000))
  wait $! || true
  if [ $ms -lt 1000 ]; then echo "ok   terminate ($ms ms)"; else echo "FAIL terminate ($ms ms)"; bad=1; fi
  # The server must have stopped too.
  sleep 0.5; busy=$(top -b -n 1 -d 0.3 | awk -v u="$USER" '$2 == u && /postgres/ { s += $9 } END { print int(s) }')
  echo "     processor use afterwards: $busy%"
  got=$(sql -c "SELECT q FROM lamina.query('SELECT count(*) AS c FROM lb') q" -c "SELECT count(*) FROM lamina.tables")
  if [ "$got" = $'{"c": 6000000}\n2' ]; then echo "ok   answers afterwards"; else echo "FAIL afterwards: $got"; bad=1; fi
done
tests/pg/cluster.sh psql "$N" -q -c "DROP DATABASE cancel"
exit $bad
