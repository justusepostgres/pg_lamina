-- psql -v source=hits -v destination=phone_model_counts -f phone-model-counts.sql
-- Both names refer to Lamina tables. This snapshot answers ClickBench Q11 and Q12.
-- Each row holds an exact distinct-user count. The rollup flag distinguishes a
-- model total from a brand breakdown, including when the brand itself is NULL.
-- Query the destination with rollup = 1 for Q11 or rollup = 0 for Q12.
-- The staging query must fit analytics.query's 10,000 output-group limit.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT 'phone_model_build_' || pg_backend_pid() AS staging
\gset
CREATE TABLE public.:"staging" AS
SELECT (j->>'rollup')::smallint AS rollup,
       (j->>'brand')::smallint AS brand,
       j->>'model' AS model,
       (j->>'users')::bigint AS users
FROM analytics.query(format(
    $query$
    SELECT grouping(mobilephone) AS rollup, mobilephone AS brand,
           mobilephonemodel AS model, count(DISTINCT userid) AS users
    FROM %I
    WHERE mobilephonemodel <> ''
    GROUP BY GROUPING SETS ((mobilephonemodel), (mobilephonemodel, mobilephone))
    $query$, :'source')) AS j;
SELECT analytics.convert_table(format('public.%I', :'staging')::regclass, :'destination');
COMMIT;
