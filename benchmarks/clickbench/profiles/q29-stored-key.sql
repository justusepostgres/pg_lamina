-- Run after phrase-model-convert.sql, with -v source=hits.
-- The profile's ref_key is the stored host expression for this workload.
\set ON_ERROR_STOP on
SELECT j FROM analytics.query(format($query$
    SELECT ref_key AS k, AVG(octet_length(referer)) AS l,
           COUNT(*) AS c, MIN(referer) AS min_ref
    FROM %I
    WHERE referer <> ''
    GROUP BY 1
    HAVING COUNT(*) > 100000
    ORDER BY l DESC, k ASC
    LIMIT 25
$query$, :'source')) AS j;
