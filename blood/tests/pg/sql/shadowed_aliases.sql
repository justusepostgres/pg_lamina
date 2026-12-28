create extension pg_lamina;
create table h(id int, ord int, g int); insert into h values (1,100,1),(2,50,1),(3,10,2);
select lamina.convert_table('h','l');
create function t(s text) returns text language plpgsql as $$ declare r text; begin execute format('select string_agg(q::text,'' '') from lamina.query(%L) q',s) into r; return r; exception when others then return sqlerrm; end $$;
create function b(s text) returns void language plpgsql as $$ begin set lamina.sql_dialect='clickhouse'; raise notice '% CH %',s,t(s); set lamina.sql_dialect='postgres'; raise notice '   PG %',t(s); end $$;
\pset format unaligned
\t
select b('SELECT id, (1000 - ord) AS ord FROM l ORDER BY ord LIMIT 1');
select b('SELECT id, (1000 - ord) AS ord FROM l ORDER BY ord + 1 LIMIT 1');
select b('SELECT id, (1000 - ord) AS ord FROM l ORDER BY -ord LIMIT 1');
select b('SELECT id, (1000 - ord) AS ord FROM l ORDER BY ord + row_number() over (order by id) LIMIT 1');
select b('SELECT id, (1000 - ord) AS ord FROM l ORDER BY row_number() over (order by ord) LIMIT 1');
select b('SELECT id, (1000 - ord) AS ord FROM l where ord > 900 ORDER BY id');
select b('SELECT id, (1000 - ord) AS ord, ord+1 AS x FROM l ORDER BY id');
select b('SELECT id, (1000 - ord) AS ord, row_number() over (order by ord) AS x FROM l ORDER BY id');
select b('SELECT g*2 AS g, count(*) c FROM l GROUP BY g ORDER BY g');
select b('SELECT g*2 AS g, count(*) c FROM l GROUP BY g+1 ORDER BY 1');
select b('SELECT g*2 AS g, count(*) c FROM l GROUP BY g HAVING g>2');
select b('SELECT g, sum(ord) AS ord FROM l GROUP BY g HAVING ord>20 order by 1');
select b('SELECT g, sum(ord) AS ord FROM l GROUP BY g HAVING sum(ord)>20 order by ord+1');
select b('SELECT g, max(ord)-min(ord) AS ord FROM l GROUP BY g order by ord+1');
select b('SELECT g, max(ord) AS id FROM l GROUP BY g order by id+1');
select b('SELECT id+1 AS id, id AS z FROM l ORDER BY id+1 DESC LIMIT 2');
select b('SELECT a.id, a.ord+b.ord AS ord FROM l a JOIN l b ON a.id=b.id ORDER BY ord+1');
select b('SELECT a.id, a.ord+b.ord AS ord FROM l a JOIN l b ON a.id=b.id where ord>100 ORDER BY 1');
select b('SELECT upper(''x'') AS g, count(*) c FROM l GROUP BY g');
select b('SELECT DISTINCT 5-g AS g FROM l ORDER BY g');
select b('SELECT DISTINCT 5-g AS g FROM l ORDER BY g+1');
select b('SELECT id, 5-g AS g FROM l LIMIT 1 BY g');
