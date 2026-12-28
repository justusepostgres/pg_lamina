#!/bin/bash
# What pg_dump keeps of the tables, and what works after a restore: dump.sh NAME, with the cluster running.
cd "$(dirname "$0")/../.."
N=$1; B=$("${PG_CONFIG:-pg_config}" --bindir)
at() { tests/pg/cluster.sh psql "$N" -d "$1" -q "${@:2}" 2>&1; }
dir=$PWD/build/pg/$N; port=$([ "$N" = rust ] && echo 55451 || echo 55450)
at postgres -c "SET client_min_messages = error" -c "DROP DATABASE IF EXISTS dumped" -c "DROP DATABASE IF EXISTS restored" -c "CREATE DATABASE dumped" -c "CREATE DATABASE restored"
at dumped -c "SET client_min_messages = error" -c "CREATE EXTENSION pg_lamina" \
  -c "CREATE TABLE h AS SELECT g AS id, g % 7 AS k, 'v' || g AS v FROM generate_series(1, 5000) g" -c "SELECT lamina.convert_table('h', 'l')" \
  -c "SELECT lamina.create_projection('l', 'p', 'SELECT k, count(*) AS c, sum(id) AS s FROM l GROUP BY k')" -c "INSERT INTO h VALUES (5001, 1, 'late')" > /dev/null
"$B/pg_dump" -h "$(tests/pg/cluster.sh socket "$N")" -p "$port" -U postgres dumped > "$dir/dump.sql"
at restored -f "$dir/dump.sql" | grep -v "^ *$\|set_config\|^-\|(1 row)" | sed "s#$dir/dump.sql#file#; s#$dir#DIR#g"
at restored -c "SELECT id, name, row_count FROM lamina.tables" -c "SELECT tgname FROM pg_trigger WHERE tgrelid = 'h'::regclass ORDER BY 1" \
  -c "INSERT INTO h VALUES (5002, 2, 'new')" -c "SELECT * FROM lamina.query('SELECT count(*) AS c FROM l')" -c "SELECT lamina.reconcile_table('l')" \
  -c "SELECT * FROM lamina.query('SELECT count(*) AS c, sum(id) AS s FROM l')" -c "SELECT lamina.compact_table('l')" \
  -c "SELECT * FROM lamina.query('SELECT count(*) AS c, sum(id) AS s FROM l')" -c "SELECT * FROM lamina.query('SELECT k, count(*) AS c, sum(id) AS s FROM l GROUP BY k ORDER BY k')" | sed "s#$dir#DIR#g"
# The files of the first database must not have changed.
at dumped -c "SELECT * FROM lamina.query('SELECT count(*) AS c, sum(id) AS s FROM l')"
