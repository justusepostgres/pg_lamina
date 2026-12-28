create extension pg_lamina;
\t on
set lamina.sql_dialect='postgres';
create table h(id int, t text, d date, c char(4), v varchar(5));
insert into h select i, 't'||i%7, date '2020-01-01'+i%100, 'c'||i%3, 'v'||i%5 from generate_series(1,20000) i;
select lamina.convert_table('h','plain');
insert into h values(100001,'new','2021-01-01','zz','zzz');
select lamina.flush_table('plain');
select lamina.query('select min(t) a from plain');
select lamina.query('select max(d) a from plain');
select lamina.query('select max(v) a from plain');
select lamina.query('select max(c) a from plain');
select lamina.query('select sum(id) a, max(c) c from plain');
select lamina.query('select min(t) a, max(c) c from plain');
select lamina.query('select t, count(*) c from plain group by 1 order by 1');
