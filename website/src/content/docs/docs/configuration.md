---
title: Configuration & Tuning
description: Configure pg_lamina storage encodings, certified segment summaries, worker execution, and per-backend caches.
---

All settings are standard PostgreSQL session/transaction GUCs under the `lamina.*` prefix. Conversion settings are persisted on `lamina.tables` and reused automatically by `append_table`, `flush_table`, and `compact_table` (existing segments are only rewritten on `compact_table`); query and ingestion settings take effect immediately in the current session.

## Automatic Ingestion

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.ingest_batch_rows` | `131072` | Delta row threshold for automatic statement-trigger flushing (`-1`–`2147483647`). Set `0` to flush every non-empty `INSERT`/`COPY` immediately into Parquet segments, or `-1` to buffer in `lamina._delta_<id>` until `lamina.flush_table` or `lamina.compact_table`. |

## Conversion: Storage & Encodings

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.storage_compression` | `zstd` | Segment compression codec: `zstd` (space) or `lz4` (decode speed). |
| `lamina.column_compression` | `{}` | JSON map overriding codec per column, e.g. `'{"region":"lz4"}'`. |
| `lamina.row_group_rows` | `131072` | Rows per Parquet row group (`1024`–`131072`). |
| `lamina.dictionary_limit_kb` | `1024` | Default Parquet dictionary page size limit in KiB (`64`–`16384`). |
| `lamina.column_dictionary_limit_kb` | `{}` | JSON map overriding dictionary limit in KiB per column. |
| `lamina.integer_encodings` | `{}` | JSON map setting `plain` or `delta` encoding for signed integer columns. |
| `lamina.bloom_columns` | *(unset)* | JSON array of columns with per-row-group Parquet Bloom filters for equality/`IN` lookups. |
| `lamina.byte_length_columns` | *(unset)* | JSON map materializing UTF-8 byte lengths (e.g. `'{"url":"url_bytes"}'`) to accelerate `octet_length` and empty-string predicates. |
| `lamina.regexp_replace_columns` | *(unset)* | JSON map deriving text columns during conversion via PostgreSQL `regexp_replace`, e.g. `'{"host":["referer","^https?://([^/]+)/.*$","\\1"]}'`. |

## Conversion: Certified Segment Summaries

Optional summaries are stored inside each WAL-logged Parquet segment. At query time, `pg_lamina` verifies exactness across all visible segments and automatically falls back to an ordinary scan whenever a filter, tie, or missing summary makes the bound inconclusive.

| Setting | Default | Accelerates |
| --- | --- | --- |
| `lamina.distinct_column` | *(unset)* | Exact `COUNT(DISTINCT col)` on a text or signed integer column. *(Leading sort keys in `convert_table_sorted` are summarized automatically.)* |
| `lamina.frequency_column` | *(unset)* | Exact top-K counts, top-K by distinct users, and lexical `ORDER BY col LIMIT N` on a text column. |
| `lamina.frequency_distinct_column` | *(unset)* | Stores exact `bigint` distinct-ID sets for frequent values of `lamina.frequency_column`. |
| `lamina.integer_frequency_column` / `lamina.integer_frequency_columns` | *(unset)* | Exact top-K counts, scalar filtered counts, and `COUNT`/`SUM`/`AVG` on up to 8 signed integer columns (JSON array for plural form). |
| `lamina.ordered_prefix_columns` | *(unset)* | JSON `[timestamp_col, text_col]` pair for ascending chronological top-K without changing primary sort order. |
| `lamina.grouped_byte_lengths` | *(unset)* | JSON `[int_key, text_col]` pair for grouped nonempty `octet_length` sums/averages. |
| `lamina.frequent_text_lengths` | *(unset)* | JSON `[text_key, text_col]` pair for `HAVING count(*) > N` grouped length and `MIN` reports. |
| `lamina.grouped_distinct_pairs` | *(unset)* | JSON `[int_key, bigint_val]` pair for grouped `COUNT(DISTINCT val)`. |

### Example: Sorted conversion with Bloom filters and certified summaries

```sql
BEGIN;
SET LOCAL lamina.storage_compression = 'zstd';
SET LOCAL lamina.bloom_columns = '["userid"]';
SET LOCAL lamina.frequency_column = 'searchphrase';
SET LOCAL lamina.integer_frequency_columns = '["userid","clientip"]';
SET LOCAL lamina.grouped_distinct_pairs = '["regionid","userid"]';

SELECT lamina.convert_table_sorted(
    'public.page_views',
    'views',
    ARRAY['searchphrase', 'mobilephonemodel']
);
COMMIT;
```

## Query Execution & Caching

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.memory_limit_mb` | `256` | Tracked DataFusion execution memory pool per query in MiB (`1`–`65536`). |
| `lamina.query_workers` | `4` | Worker threads and target partitions per analytical query (`1`–`256`). |
| `lamina.batch_size` | `32768` | Arrow record batch size in rows (`1024`–`131072`). |
| `lamina.fair_spill_pool` | `off` | Share execution memory fairly across spillable operators. |
| `lamina.metadata_cache` / `lamina.metadata_cache_mb` | `on` / `32` | Per-backend decoded Parquet metadata cache (auto-invalidated on catalog changes). |
| `lamina.statistics_cache_mb` | `8` | Per-backend file statistics cache in MiB. |
| `lamina.plan_cache` | `on` | Reuse optimized logical plans for an unchanged visible catalog. |
| `lamina.physical_plan_cache` / `lamina.physical_plan_cache_entries` | `off` / `1` | Reuse serialized physical plans (1–64 entries sharing a 64 MiB per-backend budget). |
| `lamina.condition_cache` | `off` | Negative filter cache skipping file ranges proven empty for a predicate. |
| `lamina.row_selection_cache` / `lamina.row_selection_cache_mb` | `off` / `32` | Retain completed predicate row-position selections per backend. |
| `lamina.decoded_selection_cache` / `lamina.decoded_selection_cache_mb` | `off` / `64` | Cache compact decoded batches for repeated sparse selections (requires `row_selection_cache`). |
| `lamina.encoded_counts` / `lamina.direct_statistics` | `off` / `off` | Compute supported integer `COUNT`/`SUM`/`MIN`/`MAX` directly from encoded pages and exact Parquet footers. |
| `lamina.integer_prepass` / `lamina.integer_prepass_cache` | `off` / `off` | Exact integer-key admission and row-group-minima pruning for grouped top-K queries. |
| `lamina.dictionary_filter` | `off` | Evaluate supported string filters directly on file-local dictionary codes. |
| `lamina.grouped_distinct_lists` | `off` | Specialized in-memory grouped `COUNT(DISTINCT bigint)` operator on existing tables. |
| `lamina.late_materialization` / `lamina.timestamp_window` | `off` / `off` | Two-pass late row fetching for selective wide `LIMIT` and chronological top-K queries. |
| `lamina.profile_execution` | `off` | Include detailed physical operator metrics in `lamina.profile_query`. |

Toggle summary paths with `lamina.sealed_distinct`, `lamina.frequency_summary`, `lamina.ordered_prefix`, `lamina.use_grouped_byte_lengths`, `lamina.use_grouped_distinct_pairs`, and `lamina.use_file_ordering` (all `on` by default) to compare against ordinary scans on the same table.

### Example: Session tuning for an analytical workload (~2 GiB total budget)

```sql
SET lamina.memory_limit_mb = 1536;
SET lamina.query_workers = 4;
SET lamina.physical_plan_cache = on;
SET lamina.physical_plan_cache_entries = 16;
SET lamina.condition_cache = on;
SET lamina.row_selection_cache = on;
SET lamina.row_selection_cache_mb = 128;
SET lamina.decoded_selection_cache = on;
SET lamina.decoded_selection_cache_mb = 256;
SET lamina.encoded_counts = on;
SET lamina.direct_statistics = on;
```
