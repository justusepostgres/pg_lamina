#!/bin/bash
# Background workers, a killed backend, a hard stop and a dropped database: workers.sh NAME. Leaves the cluster stopped.
C=$(cd "$(dirname "$0")" && pwd)/cluster.sh; s=$1; P="$C psql $s"; D=$(dirname "$($C data $s)")
q(){ $P -At -d t -c "$1"; }
$C stop $s >/dev/null 2>&1; $C start $s "-c shared_preload_libraries=pg_lamina -c log_min_messages=log" | tail -1; sleep 1
$P -q -d postgres -c "drop database if exists t with (force)" -c "create database t" 2>&1 | grep -v NOTICE
q "create extension pg_lamina" ; q "create table h(id int, t text); insert into h select i,'a'||i%9 from generate_series(1,20000) i"
q "select lamina.convert_table('h','plain')" 2>&1 | grep -v NOTICE
q "select backend_type, datname from pg_stat_activity where backend_type like 'pg_lamina%' order by 1"
q "select lamina.profile_query('select count(*) c, max(t) m from plain')->>'execution_mode'"
q "insert into h values (1,'zz')"; sleep 2.5
q "select pending_inserts, needs_rebuild, last_error from lamina.sync_state"; q "select lamina.query('select count(*) c, max(t) m from plain')"
q "update h set t='q' where id=5"; sleep 2.5
q "select pending_inserts, needs_rebuild, last_error from lamina.sync_state"; q "select lamina.query('select count(*) c, max(t) m, min(t) n from plain')"
echo "-- table dropped"; q "drop table h"; q "select lamina.query('select count(*) c from plain')"; q "delete from lamina.tables"; sleep 1; ls -A $D/data/pg_lamina
echo "-- crash"; q "create table g(id int, t text); insert into g select i,'a'||i%9 from generate_series(1,300000) i; select lamina.convert_table('g','g1')" 2>&1 | grep -v NOTICE
q "insert into g values(0,'x')" 
(q "begin; create table g3 as select * from g; select lamina.convert_table('g3','g2'); insert into g values(7,'y'); select lamina.compact_table('g1'); select pg_sleep(20)" >/dev/null 2>&1 &) ; sleep 3
db=$(q "select oid from pg_database where datname='t'"); find $D/data/pg_lamina/$db -maxdepth 2 | wc -l
pid=$($P -At -d postgres -c "select pid from pg_stat_activity where query like 'begin; create%'"); kill -9 $pid; sleep 5
find $D/data/pg_lamina -maxdepth 3 | sed "s#.*pg_lamina#X#" | wc -l; q "select lamina.query('select count(*) c, max(t) m, min(t) n from g1')"
echo "-- stop hard"; $C start $s 2>&1 | tail -1
(q "begin; create table g3 as select * from g; select lamina.convert_table('g3','g2'); insert into g values(7,'y'); select lamina.compact_table('g1'); select pg_sleep(20)" >/dev/null 2>&1 &) ; sleep 3
find $D/data/pg_lamina/$db -mindepth 1 -maxdepth 2 | wc -l
$C stop $s immediate;  $C start $s "-c shared_preload_libraries=pg_lamina -c log_min_messages=log" | tail -1; sleep 4
find $D/data/pg_lamina/$db -mindepth 1 -maxdepth 2 | wc -l;q "select lamina.query('select count(*) c, max(t) m, min(t) n from g1')"; q "select id,name from lamina.tables"
echo "-- drop db"; $P -q -d postgres -c "drop database t" & wait %1; sleep 7; ls -A $D/data/pg_lamina
$C stop $s; ls -A $D/data/pg_lamina
