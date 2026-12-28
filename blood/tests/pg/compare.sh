#!/bin/bash
# Run SQL files on both clusters, each in a new database, and show where the output differs: compare.sh [FILE.sql...]
H=$(cd "$(dirname "$0")" && pwd); O=$(cd "$H/../.." && pwd)/build/pg
[ $# -gt 0 ] || set -- "$H"/sql/*.sql
for f in "$@"; do
  for s in rust blood; do
    "$H/cluster.sh" psql $s -q -d postgres -c "drop database if exists t with (force)" -c "create database t" > /dev/null 2>&1
    data=$("$H/cluster.sh" data $s)
    files=$data/pg_lamina/$("$H/cluster.sh" psql $s -d t -Atc "select oid from pg_database where datname = 't'")
    sed "s#@PGDATA@#$data#g; s#@FILES@#$files#g" "$f" > "$O/$s.sql"
    "$H/cluster.sh" psql $s -d t -f "$O/$s.sql" 2>&1 | sed "s#$O/$s.sql#file#; s#$data#DATA#g; s#pg_lamina/[0-9]*#pg_lamina/DB#g" > "$O/$s.out"
  done
  echo "== $(basename "$f")"
  diff "$O/rust.out" "$O/blood.out" && echo same
done
