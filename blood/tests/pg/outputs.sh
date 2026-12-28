#!/bin/bash
# The output of every file in tests/pg/sql on one cluster, without what changes from run to run: outputs.sh NAME DIR
H=$(cd "$(dirname "$0")" && pwd); D=$2; mkdir -p "$D"
data=$("$H/cluster.sh" data "$1")
for f in "$H"/sql/*.sql; do
  "$H/cluster.sh" psql "$1" -q -d postgres -c "drop database if exists t with (force)" -c "create database t" > /dev/null 2>&1
  files=$data/pg_lamina/$("$H/cluster.sh" psql "$1" -d t -Atc "select oid from pg_database where datname = 't'")
  sed "s#@PGDATA@#$data#g; s#@FILES@#$files#g" "$f" > "$D/input"
  "$H/cluster.sh" psql "$1" -d t -f "$D/input" 2>&1 | sed -E "s#$D/input#file#; s#$data#DATA#g; s/[0-9]+\.[0-9]+ ms/N ms/g; s/\"elapsed_ms\": [0-9.]+/\"elapsed_ms\": N/; s/\"(catalog|execute)\": [0-9.]+/\"\1\": N/g; s/[0-9a-f]{16}_[0-9]+/ID/g; s#pg_lamina/[0-9]+#pg_lamina/DB#g; s/_dirty\/[0-9]+/_dirty\/DB/; s/[ -]+$//" > "$D/$(basename "$f" .sql).out"
done
rm -f "$D/input"
