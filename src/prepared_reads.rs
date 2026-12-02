//! Fixed SPI plans, owned and used only by the PostgreSQL backend thread.
//! PostgreSQL retains responsibility for dependency invalidation and snapshots;
//! no tuple, argument datum, result or Rust worker reference is retained.
use pgrx::{
    datum::DatumWithOid,
    pg_sys,
    spi::{OwnedPreparedStatement, SpiClient, SpiResult, SpiTupleTable},
};
use std::cell::RefCell;

pub enum Read {
    Catalog,
    CatalogIdentities,
    Range,
    Ranges,
}

// All send functions below emit fixed-width, network-order binary values.
macro_rules! catalog_query {
    ($before:literal, $select_extra:literal, $after:literal) => {
        concat!(
            "WITH matched AS MATERIALIZED (",
            "SELECT base.id,base.name,base.raw_delta,d.qualified_delta,d.delta_nonempty ",
            "FROM (SELECT tbl.id,tbl.name,pg_catalog.to_jsonb(tbl)->>'delta_table' AS raw_delta ",
            "FROM lamina.tables tbl WHERE tbl.name=ANY($1)) base ",
            "LEFT JOIN LATERAL (",
            "SELECT pg_catalog.format('%I.%I',n.nspname,c.relname) AS qualified_delta,",
            "pg_catalog.pg_relation_size(c.oid,'main')>0 AS delta_nonempty ",
            "FROM pg_catalog.pg_class c ",
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace ",
            "WHERE base.raw_delta IS NOT NULL AND c.oid=pg_catalog.to_regclass(base.raw_delta) ",
            "AND n.nspname='lamina' AND c.relkind='r') d ON true) ",
            $before,
            "pg_catalog.xidsend(s.xmin)||pg_catalog.tidsend(s.ctid)||pg_catalog.int4send(s.ordinal)||pg_catalog.int4send(octet_length(s.data)) AS token",
            $select_extra,
            " FROM matched t JOIN lamina.segments s ON s.table_id=t.id",
            $after
        )
    };
}
const CATALOG_SQL: &str = catalog_query!(
    "SELECT t.name, t.id, s.ordinal, octet_length(s.data)::bigint, CASE WHEN $2 THEN substring(s.data FROM greatest(octet_length(s.data)-8192,0)+1) ELSE NULL::bytea END, pg_catalog.oidsend(s.tableoid)||pg_catalog.oidsend(pg_catalog.pg_relation_filenode(s.tableoid))||",
    ", t.raw_delta, t.qualified_delta, t.delta_nonempty",
    " ORDER BY t.name,t.id,s.tableoid,s.ordinal");
// Limit before ordering. If more rows are visible than the cached count,
// any extra row disproves equality, regardless of its position.
const CATALOG_IDENTITIES_SQL: &str = catalog_query!(
    "SELECT name,id,pg_catalog.oidsend(rel)||pg_catalog.oidsend(pg_catalog.pg_relation_filenode(rel)),string_agg(token,''::bytea ORDER BY ordinal),raw_delta,qualified_delta,delta_nonempty FROM (SELECT t.name,t.id,t.raw_delta,t.qualified_delta,t.delta_nonempty,s.tableoid AS rel,s.ordinal,",
    "",
    " LIMIT $2) visible GROUP BY name,id,rel,raw_delta,qualified_delta,delta_nonempty ORDER BY name,id,rel");
const RANGE_SQL: &str =
    "SELECT substring(data FROM $3 FOR $4) FROM lamina.segments WHERE table_id=$1 AND ordinal=$2";

const RANGES_SQL: &str = "SELECT string_agg(substring(data FROM $3 FOR $4), ''::bytea ORDER BY ordinal) FROM lamina.segments WHERE table_id=$1 AND ordinal BETWEEN $2 AND $5";

thread_local! {
    static PLANS: RefCell<[Option<OwnedPreparedStatement>; 4]> = const { RefCell::new([None, None, None, None]) };
}

pub fn select<'conn>(
    client: &SpiClient<'conn>,
    read: Read,
    args: &[DatumWithOid<'_>],
) -> SpiResult<SpiTupleTable<'conn>> {
    let (index, sql, types) = match read {
        Read::Catalog => (
            0,
            CATALOG_SQL,
            vec![pg_sys::TEXTARRAYOID.into(), pg_sys::BOOLOID.into()],
        ),
        Read::CatalogIdentities => (
            3,
            CATALOG_IDENTITIES_SQL,
            vec![pg_sys::TEXTARRAYOID.into(), pg_sys::INT8OID.into()],
        ),
        Read::Range => (
            1,
            RANGE_SQL,
            vec![
                pg_sys::INT8OID.into(),
                pg_sys::INT4OID.into(),
                pg_sys::INT4OID.into(),
                pg_sys::INT4OID.into(),
            ],
        ),
        Read::Ranges => (
            2,
            RANGES_SQL,
            vec![
                pg_sys::INT8OID.into(),
                pg_sys::INT4OID.into(),
                pg_sys::INT4OID.into(),
                pg_sys::INT4OID.into(),
                pg_sys::INT4OID.into(),
            ],
        ),
    };
    if !crate::PREPARED_READS.get() {
        return client.select(sql, None, args);
    }
    PLANS.with(|plans| {
        let mut plans = plans.borrow_mut();
        if plans[index].is_none() {
            plans[index] = Some(client.prepare(sql, &types)?.keep());
        }
        client.select(plans[index].as_ref().unwrap(), None, args)
    })
}
