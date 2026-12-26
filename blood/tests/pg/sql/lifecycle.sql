create extension pg_lamina;
\t on
\pset format unaligned
set lamina.sql_dialect='postgres';
create table h(id int, t text, d date, ts timestamp, f float8, ok boolean, c char(4), v varchar(5));
insert into h select i, 't'||i%7, date '2020-01-01'+i%100, timestamp '2020-01-01'+i*interval '1 hour', i/4.0, i%2=0, 'c'||i%3, 'v'||i%5 from generate_series(1,20000) i;
select lamina.convert_table('h','plain');
select lamina.convert_table_sorted('h','sorted',array['t','id']);
create view st as select t.name,t.row_count,t.sort_keys,t.partition_by,t.delta_table is not null d,s.pending_inserts,s.needs_rebuild,s.dirty_since is null c,s.next_part_id,s.last_error,(select string_agg(row_count||case when is_appended then 'a' else '' end||':'||partition_is_null||partition_key,' ' order by is_appended,partition_is_null,partition_key,part_id) from lamina.parts p where p.table_id=t.id) parts from lamina.tables t left join lamina.sync_state s on s.table_id=t.id order by t.id;
create function q(n text) returns setof jsonb language sql as $$select * from lamina.query('select count(*) n, sum(id) s, min(t) a, max(d) b, sum(f) f, max(v) v, max(c) c from '||n)$$;
insert into h values(100001,'new',null,'2021-01-01',1e10,null,'zz','zzz');
select lamina.flush_table('plain'); select * from st; select q('plain');
insert into h values(100002,'new2',null,'2021-01-02',1e10,null,'zz','zzz');
select lamina.compact_table('plain'); select lamina.reconcile_table('sorted'); select * from st; select q('plain'); select q('sorted');
delete from h where id%10=0; select * from st;
select lamina.reconcile_all(); select * from st; select q('plain'); select q('sorted');
select lamina.reconcile_table('plain'); select lamina.compact_table('nope'); 
create table app as select * from h where id<100; select lamina.append_table('app','sorted'); 
create table app as select * from h where id<50; select lamina.append_table('app','plain','keep');
select * from st; select lamina.compact_table('plain'); select * from st;
alter table h add column n1 int default 7; alter table h add column n2 text; alter table h rename column f to ff; alter table h alter column id type bigint; alter table h drop column ok; alter table h alter column v type text; alter table h alter column ts type date using ts::date;
select * from st; select lamina.reconcile_all(); select * from st;
select lamina.query('select id,t,n1,n2,ff,v,ts,c from plain where id<4 order by 1,2,3');
select lamina.query('select id,t,n1,n2,ff,v,ts,c from sorted where id<4 order by 1,2,3');
alter table h rename to h9; select * from st; insert into h9(id) values(5); select lamina.reconcile_all(); select * from st;
select lamina.set_partition_by('plain','toYYYYMM(d)'); select * from st; select * from lamina.list_partitions('plain'); select * from lamina.list_partitions('sorted');
insert into h9(id,d) values(6,'2020-02-02'),(7,'2021-03-03'),(8,null); select lamina.flush_table('plain'); select * from st;
select lamina.compact_partition('plain',null); select lamina.compact_partition('plain','202002'); select lamina.compact_partition('plain','1'); select * from st;
select lamina.detach_partition('plain','202002'); select lamina.drop_partition('plain','202103'); select lamina.truncate_partition('plain',null); select lamina.drop_partition('plain','202103'); select * from st;
select lamina.query('select count(*) n, sum(id) s from plain');
select lamina.drop_partition('sorted','x'); select lamina.set_partition_by('sorted','bad'); select lamina.set_partition_by('sorted',''); select lamina.set_partition_by('sorted','c'); select * from lamina.list_partitions('sorted');
select lamina.set_partition_by('plain','date_trunc(''month'',d)'); select * from lamina.list_partitions('plain');
create table app2 as select * from h9 where id<30; select lamina.append_table('app2','plain'); select * from lamina.list_partitions('plain'); select lamina.compact_table('plain'); select * from st;
drop table h9; select * from st; select lamina.reconcile_table('plain'); select lamina.compact_table('plain');
begin; select lamina.set_partition_by('sorted','t'); rollback; select * from lamina.list_partitions('sorted');
\! ls -R @FILES@ | grep -c part.meta
delete from lamina.tables;
\! find @FILES@ | wc -l
