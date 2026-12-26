create extension pg_lamina;
\set ON_ERROR_STOP 0
create table h(id int, b bigint, s smallint, t text, v varchar(10), c char(5), d date, ts timestamp, f float8, ok boolean);
insert into h select i, i*1000, i%100, 'text '||(i%7), 'v'||(i%3), 'c'||(i%4), date '2020-01-01'+(i%365), timestamp '2020-01-01'+i*interval '1 minute', i/3.0, i%2=0 from generate_series(1,20000) i;
insert into h values(null,null,null,null,null,null,null,null,null,null);
select lamina.convert_table('h','h1');
select lamina.convert_table_sorted('h','h2',array['t','id']);
select * from lamina.query('select count(*) n, sum(id) s, min(d) d, max(ts) ts, avg(f) f from h1');
select * from lamina.query('select t, c, count(*) n from h2 group by t, c order by 1,2 limit 5');
select * from lamina.query('select * from h1 where id = 7');
select * from lamina.explain('select count(*) from h2 where t = ''text 3''');
select lamina.profile_query('select count(*) c from h2 where id < 10');
select * from lamina.query('explain analyze select count(*) from h2 where id<10');
select * from lamina.query('select * from nosuch');
select * from lamina.query('select id+t from h1');
insert into h select 1,1,1,'x','y','z','2021-01-01','2021-01-01',1,true from generate_series(1,5);
select count(*) from lamina._delta_1;
create table h9 as select * from h limit 10;
select lamina.append_table('h9','h1'); select to_regclass('h9');
select * from lamina.query('select count(*) from h1');
begin; delete from lamina.tables where name='h2'; select tgname from pg_trigger where tgrelid='h'::regclass; rollback;
\! ls @FILES@/*
select * from lamina.query('select count(*) from h2');
delete from lamina.tables where name='h2';select tgname from pg_trigger where tgrelid='h'::regclass;
\! ls @FILES@/*
begin; select lamina.convert_table('h','h3'); rollback;
\! ls @FILES@/*
select lamina.convert_table('h','h1');
select lamina.convert_table('nosuch','h1');
\d
