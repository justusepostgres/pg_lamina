-- Run against a loaded ClickBench heap on PostgreSQL 17 with pg_analytics installed.
-- Supply the schema-qualified source regclass and lowercase Lamina destination name.
-- Conversion drops the named heap on commit. The index supplies the conversion order.
\set ON_ERROR_STOP on
BEGIN;
SELECT format('CREATE INDEX ON %s ((searchphrase::text COLLATE "C"), (mobilephonemodel::text COLLATE "C"))', :'source'::regclass)
\gexec
SELECT format('ANALYZE %s', :'source'::regclass)
\gexec
SET LOCAL work_mem = '1GB';
SET LOCAL enable_seqscan = off;
SET LOCAL enable_sort = off;
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL analytics.distinct_column = 'userid';
SET LOCAL analytics.frequency_column = 'searchphrase';
SET LOCAL analytics.grouped_byte_lengths = '["counterid", "url"]';
SET LOCAL analytics.ordered_prefix_columns = '["eventtime", "searchphrase"]';
SET LOCAL analytics.dictionary_limit_kb = '1024';
SET LOCAL analytics.integer_frequency_columns = '["advengineid", "resolutionwidth", "userid", "regionid", "counterid", "clientip", "searchengineid", "isrefresh"]';
SET LOCAL analytics.grouped_distinct_pairs = '["regionid","userid"]';
SET LOCAL analytics.regexp_replace_columns = '{"ref_key": ["referer", "(?s)^https?://(?:www[.])?([^/]+)/.*$", "\\1"]}';
SET LOCAL analytics.frequent_text_lengths = '["ref_key","referer"]';
SELECT analytics.convert_table_sorted(:'source'::regclass, :'destination',
                                      ARRAY['searchphrase', 'mobilephonemodel']);
COMMIT;
