create extension pg_lamina;
\t on
create table h(id int, t text);
insert into h select i, chr(39)||(i%7) from generate_series(1,20000) i;
select lamina.convert_table($$h$$,$$plain$$);
select lamina.query($$select min(t) a from plain$$);
select lamina.query($$select count(*) a from plain where t > chr(3)$$);
insert into h values(3,$$x$$);
select lamina.flush_table($$plain$$);
select lamina.query($$select count(*) a from plain where t like $q$%x%$q$ $$);
select lamina.query($$select t,id from plain limit 1$$);
