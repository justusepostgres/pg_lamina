create extension pg_lamina;
create table h(id int, sm smallint, big bigint, f float8, b bool, d date, ts timestamp, t text collate "C", v varchar(12), c char(6), n text);
insert into h select i, (i%50)::smallint, (i::bigint*7919)%100003-50000, case i%11 when 0 then null when 1 then 'NaN' when 2 then '-Infinity' else (i%1000)/8.0 end, case i%3 when 0 then true when 1 then false end,
 date '2023-01-01'+(i%900), timestamp '2023-01-01'+ i*interval '7 minutes 1.000001 seconds', 'k'||(i%200), case when i%7=0 then null else 'v'||(i%13) end, case i%4 when 0 then 'ab' when 1 then 'abcdef' when 2 then '' end, case when i%5=0 then 'it''s \ x%' else 'żółw '||i end from generate_series(1,60000) i;
select lamina.convert_table_sorted('h','p',array['ts']);
\d p
create function chk(cond text) returns text language plpgsql as $$ declare a text; b text; begin
 execute 'select count(*)||'':''||coalesce(sum(id),0)||'':''||coalesce(md5(string_agg(x::text,''|'' order by id)),'''') from h x where '||cond into a;
 execute 'select count(*)||'':''||coalesce(sum(id),0)||'':''||coalesce(md5(string_agg(x::text,''|'' order by id)),'''') from p x where '||cond into b;
 return case when a=b then 'same '||split_part(a,':',1) else 'DIFFERENT '||a||' '||b end; end $$;
select cond, chk(cond) from unnest(array['true','id=5','id<>5','5<id and id<=900','sm=3','sm in (1,2,null)','sm not in (1,2)','sm not in (1,2,null)','big<-49000','f=''NaN''','f>100','f<=0','f is null','f=''-Infinity''',
 'b','not b','b is true','b is not true','b is false','b is not false','b is unknown','b is not unknown','not (b is true)','not (b is false)','d=''2023-05-05''','d>=''2025-01-01''','ts<''2023-01-02 03:04:05.5''','d>ts','ts=d',
 't=''k5''','t<''k15''','t>=''k9''','t like ''k1%''','t not like ''%9''','t like ''_1_''','v=''v3''','v is null','v like ''v1_''','v = any(array[''v1'',''v2''])','c=''ab''','c=''ab   ''','c=''''','c<>''abcdef''','c in (''ab'','''')','c like ''ab%''','c is not null and length(c)=2',
 'n=''it''''s \ x%''','n like ''%\%''','n like ''%\\ x%''','n like ''żółw 1%''','lower(n)=''żółw 77''','id%1000=7 and sm<10','id<100 or sm=49','id<100 or lower(t)=''k3''','not (id<59990 or t=''k7'')','not (id<100 and lower(t)=''k3'')',
 'date_trunc(''month'',ts)=''2023-03-01''','date_trunc(''month'',d)>''2025-04-01''','extract(year from ts)=2023','extract(year from d)=2024.0','date_part(''year'',d)>2024','2024=extract(year from d)','date_trunc(''day'',ts) between ''2023-02-01'' and ''2023-02-03''','id = any(''{}'')','id <> all(''{}'')','id=(select max(id) from h)','id in (select sm from h where id<9)','x.*::text like ''(77,%'' ','ctid is not null and id=3']) cond;
select id,c,v,octet_length(c) from p where id<5 order by id;
explain (costs off) select count(*) from p;
explain (costs off) select id from p where ts<'2023-01-03' and lower(t)='a';
explain (costs off) select id from p where ts<'2023-01-03';
explain (costs off) select * from p where t='nope';
explain (analyze, costs off, timing off, summary off, buffers off) select count(*) from p where ts<'2023-01-03';
explain (costs off) select 1 from p where random()<2;
prepare q(int, text) as select count(*), min(t) from p where id<$1 and t=$2; execute q(1000,'k3'); execute q(5000,'k4'); execute q(1000,'k3'); execute q(1000,'k3');execute q(1000,'k3');execute q(null,'k3'); explain (costs off) execute q(1000,'k5');
set plan_cache_mode=force_generic_plan; execute q(1000,'k3'); explain (costs off) execute q(1000,'k5'); reset plan_cache_mode;
select a.i,(select count(*) from p where id<=a.i and sm=a.i) from generate_series(1,5) a(i);
set enable_hashjoin=off; set enable_mergejoin=off; set enable_material=off;
select count(*), sum(p.id) from (select i from generate_series(1,20) i) a join p on p.id=a.i;
select count(*) from p a, p b where a.id<4 and b.id<4; reset all;
begin; declare c scroll cursor for select id from p order by id; fetch 3 from c; fetch backward 2 from c; close c; declare d cursor for select id from p; fetch 2 from d; savepoint s; select 1/0; rollback to s; fetch 2 from d; commit;
begin; declare d cursor with hold for select id from p where id<5 order by 1; commit; fetch all from d; close d;
select id from p limit 3; select t from p order by t limit 2;
insert into p(id) values(1); update p set id=1; delete from p;
create foreign table z(id bigint) server lamina_server options(table_name 'p'); select * from z;
drop foreign table z; create foreign table z(nope int) server lamina_server options(table_name 'p'); select * from z;
drop foreign table z; create foreign table z(v varchar(2), c text, id int) server lamina_server options(table_name 'p'); select v,c,count(*) from z where v='v1' and c='ab' group by 1,2; select count(*) from z where v='v1'; explain(costs off) select id from z where v='v1' and id<10; select id, '['||c||']' from z where id<5 order by 1;
drop foreign table z; create foreign table z(id int) server lamina_server options(table_name 'missing'); select * from z;
create foreign table z2(id int) server lamina_server; create foreign table z2(id int) server lamina_server options(foo 'x'); create foreign table z2(id int) server lamina_server options(table_name '  '); create server s2 foreign data wrapper lamina_fdw options(a 'b');
select lamina.create_foreign_table('p'); select lamina.create_foreign_table('p','p2'); select count(*) from p2; select lamina.create_foreign_table('p','p2'); select lamina.create_foreign_table('nope','p3'); select lamina.create_foreign_table('p','p3','no'); select lamina.create_foreign_table('p','p3','pg_catalog'); select lamina.create_foreign_table(null); select lamina.create_foreign_table('p',' ');
create table e(a int,b text); select lamina.convert_table('e','ee'); select * from ee; select count(*) from ee where a=1; explain (costs off) select * from ee; insert into e values(1,'x'); select lamina.flush_table('ee'); select * from ee;
drop role if exists joe; create role joe; grant usage on schema public to joe; set role joe; select count(*) from p; reset role; grant select on p to joe; set role joe; select count(*) from p; explain (costs off) select count(*) from p where id<5; select lamina.query('select 1'); reset role;
grant create on schema public to joe; grant usage on foreign server lamina_server to joe; set role joe; create foreign table j1(id int) server lamina_server options(table_name 'p'); select count(*) from j1; create foreign table j2(id int) server lamina_server options(table_name 'ee'); reset role; revoke select on p from joe; set role joe; select count(*) from j1; reset role; drop owned by joe; drop role joe;
select lamina.set_partition_by('p','date_trunc(''month'', ts)');
explain (costs off) select id from p where date_trunc('month',ts)='2023-03-01'; explain (costs off) select id from p where ts>='2023-10-01'; select chk('date_trunc(''month'',ts)=''2023-03-01'''), chk('ts>=''2023-10-01''');
select lamina.create_projection('p','byid','select id, t, sm from p',array['id']); explain (costs off) select t from p where id=77; select t from p where id=77; explain (costs off) select v from p where id=77;
select count(*) from p tablesample system(10); analyze p; select count(*) from (select * from p for update) x; select tableoid::regclass, id from p where id=1;
select pg_advisory_unlock_all(); select count(*) from pg_locks where locktype='advisory';
