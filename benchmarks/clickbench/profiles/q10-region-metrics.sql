-- Run after phrase-model-query.sql with -v source=hits.
-- Keep the summary and subsequent reads within one snapshot.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
CREATE TEMP TABLE region_metrics ON COMMIT DROP AS
SELECT x.* FROM analytics.query(format($q$
    SELECT regionid AS id, sum(advengineid) AS s, count(*) AS c,
           avg(resolutionwidth) AS a FROM %I GROUP BY regionid
$q$, :'source')) j
CROSS JOIN LATERAL jsonb_to_record(j) x(id integer,s bigint,c bigint,a double precision);

WITH leaders AS MATERIALIZED (
    SELECT * FROM region_metrics ORDER BY c DESC,id LIMIT 10
), distinct_users AS (
    SELECT x.* FROM analytics.query(format($q$
        SELECT regionid AS id,count(DISTINCT userid) AS n FROM %I GROUP BY regionid
    $q$, :'source')) j CROSS JOIN LATERAL jsonb_to_record(j) x(id integer,n bigint)
)
SELECT g.*,d.n FROM leaders g JOIN distinct_users d ON d.id IS NOT DISTINCT FROM g.id
ORDER BY g.c DESC,g.id;
COMMIT;
