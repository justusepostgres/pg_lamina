#!/bin/bash
# Times of foreign scans, then cancelled, killed and abandoned ones: foreign_speed.sh NAME
C=$(cd "$(dirname "$0")" && pwd)/cluster.sh; N=$1; P="$C psql $N"
$P -q -d postgres -c "drop database if exists sp" -c "create database sp" >/dev/null 2>&1
S="$P -q -d sp"
$S <<'Q' 2>&1 | grep -v "^$" | tail -5
create extension pg_lamina;
create table h(id bigint, k int, d date, ts timestamp, f float8, t text, n float8);
insert into h select g, g%1000, date '2020-01-01'+(g/10000)::int, timestamp '2020-01-01'+g*interval '1 second', g*0.5, 'text value '||(g%5000), (g%100000)/100.0 from generate_series(1,5000000) g;
select lamina.convert_table('h','p');
create foreign table f(id bigint, k int, d date, ts timestamp, f float8, t text, n float8) server lamina_server options(table_name 'p');
Q
best() { for i in 1 2 3; do $S -c '\timing' -c "$1" | grep Time | sed 's/Time: //;s/ ms.*//'; done | sort -n | head -1; }
while read -r q; do printf '%10s  %s\n' "$(best "$q")" "$q"; done <<'Q'
select count(*) from f
select sum(id), sum(k) from f
select count(t), min(n), max(ts) from f
select count(*) from (select * from f offset 0) x where x.id is not null
select k, count(*), avg(f) from f where d between '2020-03-01' and '2020-04-01' group by k order by 1 limit 3
select * from f where id = 4000000
select * from f where t = 'text value 77' limit 5
select * from f limit 10
select count(*) from f join (select distinct k from f where id<100) x using(k)
Q
echo cancel; $S -c "set statement_timeout=150" -c "select count(*) from (select * from f offset 0) x where t||n = 'q'" 2>&1
$S -c "select count(*) from (select * from f offset 0) x where t||n = 'q'" >$(dirname "$($C data $N)")/killed.txt 2>&1 & sleep .4
$S -At -c "select pg_terminate_backend(pid) from pg_stat_activity where query like 'select count(*) from (select%' and pid<>pg_backend_pid()"; wait; cat $(dirname "$($C data $N)")/killed.txt
$S -c "begin" -c "declare c cursor for select * from f" -c "fetch 1 from c" -c "savepoint a" -c "declare d cursor for select * from f where k=3" -c "fetch 1 from d" -c "rollback to a" -c "fetch 1 from c" -c "select 1/0" -c "rollback" -c "select count(*) from f" 2>&1
$S -c "drop table h" -c "select count(*) from pg_locks where locktype='advisory'" 2>&1
tail -3 $(dirname "$($C data $N)")/log
