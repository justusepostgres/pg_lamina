\set ON_ERROR_STOP on
SELECT json_build_object('recovery',pg_is_in_recovery(),'extension',(SELECT extversion FROM pg_extension WHERE extname='pg_lamina'));
DO $$ BEGIN
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cnpg_events') q)='131073';
 ASSERT (SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM cnpg_events WHERE payload IS NULL') q)='18724';
 ASSERT (SELECT q->>'payload' FROM lamina.query('SELECT payload FROM cnpg_events WHERE id=131073') q)='世界-131073';
 ASSERT (SELECT count(*) FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='cnpg_events'))=2;
END $$;
SELECT json_agg(json_build_object('ordinal',ordinal,'sha256',encode(sha256(data),'hex')) ORDER BY ordinal)
FROM lamina.segments WHERE table_id=(SELECT id FROM lamina.tables WHERE name='cnpg_events');
SELECT json_agg(json_build_object('name',t.name,'row_count',t.row_count,'ordinal',s.ordinal,'sha256',encode(sha256(s.data),'hex')) ORDER BY t.name,s.ordinal)
FROM lamina.tables t JOIN lamina.segments s ON s.table_id=t.id;
