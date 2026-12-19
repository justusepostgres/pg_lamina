<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/pg-lamina-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/pg-lamina-logo.svg">
    <img alt="pg_lamina" src="assets/pg-lamina-logo.svg" width="520">
  </picture>
</p>

<p align="center">
  <strong>Native columnar analytics inside PostgreSQL.</strong><br>
  Pure-Rust granular columnar storage and vectorized SIMD query engine inside PostgreSQL 17, 18, and 19 — zero external services, zero DataFusion.
</p>

<p align="center">
  <a href="https://github.com/justusepostgres/pg_lamina/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/justusepostgres/pg_lamina/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/justusepostgres/pg_lamina/releases"><img alt="Releases" src="https://img.shields.io/github/v/release/justusepostgres/pg_lamina?include_prereleases&label=release"></a>
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <img alt="PostgreSQL 17–19" src="https://img.shields.io/badge/PostgreSQL-17%20|%2018%20|%2019-336791">
  <img alt="Pure Rust Native Engine" src="https://img.shields.io/badge/Engine-Pure%20Rust%20Native%20SIMD-000000">
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="24">
  </a><br>
  <sub>A <a href="https://github.com/justusepostgres">justusepostgres</a> project</sub>
</p>

---

## Why pg_lamina?

`pg_lamina` brings OLAP-class columnar storage and vectorized SIMD query execution into PostgreSQL 17, 18, and 19 without introducing an external database, ETL pipeline, or separate storage engine to operate.

- **Native Granular Columnar Storage** — 8,192-row granules with sparse primary-key index (`primary.idx`), per-granule min/max/sum zone maps (`.mm`), 64 Kb per-granule trigram Bloom filters (`.bf`), `DictU16` dictionary encoding, varint string lengths, compact string `.lbin` length subcolumns, and adaptive `Zstd` / `LZ4` block compression.
- **Pure-Rust Vectorized SIMD Engine (Zero DataFusion)** — Persistent PostgreSQL background worker with pre-warmed `rayon` thread pool, `mimalloc` allocator, lock-free `pread` FD cache, whole-granule SIMD `memmem` substring filtering, late materialization, streaming RLE pre-aggregation, and zero-hash-table Pass-1 radix scatter.
- **Direct Bulk & Transactional Conversion** — Ingest Parquet directly (`lamina.ingest_parquet`) or convert existing PostgreSQL heap tables (`lamina.convert_table`, `lamina.convert_table_sorted`) with transactional `COMMIT` / `ROLLBACK` semantics and automatic background reconciliation for heap `INSERT`, `UPDATE`, `DELETE`, and `TRUNCATE` changes.
- **No external infrastructure** — Install the extension and query columnar tables directly from any PostgreSQL client (`lamina.query(...)`).

---

## Official ClickBench Leaderboard Results (`v0.4.0`, untuned)

Published on the official [ClickBench Leaderboard](https://benchmark.clickhouse.com/) ([ClickHouse/ClickBench#4150](https://github.com/ClickHouse/ClickBench/pull/4150)) — executed by ClickBench's AWS CI runners across 8 instance types (x86_64 and ARM64, 99,997,497 rows × 105 columns, default untuned configuration, **0 nulls, 0 concurrent errors**):

### `c6a.4xlarge` (16 vCPU, 32 GiB RAM, 165 complete systems)

| Engine | Load Time | Data Size | Total Cold (43q) | Total Hot (43q) | Nulls |
| --- | ---: | ---: | ---: | ---: | :---: |
| **pg_lamina v0.4.0** | **119 s** | 11.55 GB | **62.18 s** (`#12 / 165`) | **11.03 s** (`#14 / 165`) | 0 |
| ClickHouse (untuned) | 156 s | 9.04 GB | 89.26 s | 9.22 s | 0 |
| pg_clickhouse (untuned) | 147 s | 9.04 GB | 76.43 s | 15.20 s | 0 |
| DuckDB (untuned) | 55.6 s | 14.37 GB | 82.89 s | 24.88 s | 0 |
| pg_lamina v0.3.1 (DataFusion) | 716 s | 13.54 GB | 354.50 s | 62.72 s | 0 |

### Multi-Machine Scaling vs ClickHouse (Untuned)

| Machine | `pg_lamina` Load | CH Load | `pg_lamina` Cold | CH Cold | `pg_lamina` Hot | Concurrent QPS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`c6a.4xlarge`** | **119 s** *(−37 s)* | 156 s | **62.18 s** *(−27.1 s)* | 89.26 s | **11.03 s** | 3.76 |
| **`c8g.4xlarge`** *(arm64)* | **99 s** *(−50 s)* | 149 s | **57.67 s** *(−27.6 s)* | 85.27 s | **5.90 s** | 7.38 |
| **`c6a.metal`** | **101 s** *(−17 s)* | 118 s | **58.18 s** *(−18.4 s)* | 76.53 s | **4.26 s** | 12.67 |
| **`c7a.metal-48xl`** | **99 s** *(−7 s)* | 106 s | **58.05 s** *(−16.8 s)* | 74.83 s | **3.37 s** | 15.37 |
| **`c8g.metal-48xl`** *(arm64)* | **90 s** *(−16 s)* | 106 s | **58.87 s** *(−14.8 s)* | 73.64 s | **3.29 s** | 14.67 |

- **Beats ClickHouse (untuned) on both Load Time and Cold queries across every major x86_64 and ARM64 instance type** while running natively inside PostgreSQL 17.
- **#1 fastest PostgreSQL analytics extension on ClickBench** — **27% faster Hot than `pg_clickhouse`** and **2.3× faster Hot than DuckDB** on `c6a.4xlarge`.
- **5.7× faster Hot**, **5.7× faster Cold**, and **6.0× faster Load** than `pg_lamina v0.3.1` (DataFusion).

---

## Quick Start

Connect to PostgreSQL (17, 18, or 19) as a superuser and enable the extension:

```sql
CREATE EXTENSION pg_lamina;
```

### 1. Convert a heap table transactionally (or ingest Parquet)

Conversion streams an existing logged heap table into columnar parts under `$PGDATA/pg_lamina/`, preserves the source heap table on `COMMIT`, and attaches statement-level change-tracking triggers (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`) so subsequent OLTP writes stay in sync automatically. Use `ROLLBACK` to discard the conversion and leave the original heap untouched.

```sql
CREATE TABLE public.events_source (
    event_id    bigint,
    region      text,
    amount      double precision,
    occurred_at timestamp
);

INSERT INTO public.events_source VALUES
    (1, 'west', 25.0, '2026-01-01 10:00:00'),
    (2, 'east', 40.0, '2026-01-01 11:00:00'),
    (3, 'west', 15.0, '2026-01-02 09:00:00');

BEGIN;
SELECT lamina.convert_table('public.events_source', 'events');

-- Verify before committing
SELECT * FROM lamina.query('SELECT COUNT(*) AS row_count FROM events');
COMMIT;
```

For range scans and sparse primary-key pruning, convert in a defined sort order (ascending, `NULLS LAST`):

```sql
SELECT lamina.convert_table_sorted(
    'public.events_source',
    'events',
    ARRAY['occurred_at', 'event_id']
);
```

To bulk-load local Parquet files directly without staging through a heap table:

```sql
SELECT lamina.ingest_parquet('/data/events.parquet', 'events');
```

### 2. Auto-reconcile, append, and compact

When `shared_preload_libraries = 'pg_lamina'` is enabled, the `pg_lamina reconciler` background worker polls every `lamina.reconcile_interval_ms` (default `1000` ms) and reconciles dirty heap-backed tables automatically without blocking OLTP transactions (`FOR UPDATE SKIP LOCKED`):

- **`INSERT` / `COPY`** rows are buffered in `lamina._delta_<id>` and flushed incrementally into new immutable columnar parts.
- **`UPDATE` / `DELETE` / `TRUNCATE`** mark the table for an atomic rebuild into fresh monotonic part IDs and swap `lamina.parts` cleanly on commit.

```sql
-- Normal OLTP writes on the preserved heap table are reconciled automatically in the background:
INSERT INTO public.events_source VALUES
    (4, 'north', 30.0, '2026-01-03 08:30:00');
UPDATE public.events_source SET amount = 55.0 WHERE event_id = 2;
DELETE FROM public.events_source WHERE event_id = 1;

-- Or trigger immediate on-demand reconciliation (also works without shared_preload_libraries):
SELECT lamina.reconcile_table('events');
SELECT * FROM lamina.query('SELECT COUNT(*) AS row_count, SUM(amount) AS total FROM events');

-- Inspect sync status and pending changes:
SELECT * FROM lamina.sync_state;
```

For batch loading, stage rows in a schema-compatible heap table and call `lamina.append_table(source, destination, cleanup)` (`'drop'`, `'truncate'`, or `'keep'`), or compact parts via `lamina.compact_table`:

```sql
CREATE TABLE public.events_batch (LIKE public.events_source);
INSERT INTO public.events_batch VALUES (5, 'south', 50.0, '2026-01-04 12:00:00');

-- Append batch as a new columnar part, then drop staging table
SELECT lamina.append_table('public.events_batch', 'events', 'drop');

-- Rebuild linked heap table into clean sorted part(s)
SELECT lamina.compact_table('events');
```

### 3. Query and profile

Analytical tables live in the `lamina` catalog (not as PostgreSQL relations). Run DataFusion SQL through `lamina.query`, which returns `SETOF jsonb`:

```sql
SELECT * FROM lamina.query($$
    SELECT region, COUNT(*) AS event_count, SUM(amount) AS total
    FROM events
    GROUP BY region
    ORDER BY total DESC
$$);
```

Inspect catalog metadata, query plans, and execution/cache telemetry:

```sql
-- List converted tables
SELECT name, row_count, created_at FROM lamina.tables ORDER BY name;

-- Inspect the DataFusion execution plan
SELECT * FROM lamina.query('EXPLAIN SELECT region, SUM(amount) FROM events GROUP BY region');

-- Profile timing, strategy selection, and cache usage
SELECT lamina.profile_query('SELECT region, COUNT(*) FROM events GROUP BY region');
```

---

## Installation

### Ubuntu 24.04 Prebuilt Package (PostgreSQL 17, 18, 19 · amd64 & arm64)

Prebuilt tarballs for Ubuntu 24.04 (`noble`) across **PostgreSQL 17, 18, and 19** on both `x86_64` (`amd64`) and `aarch64` (`arm64`) are published on [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases/tag/v0.2.0):

```sh
# 1. Choose your PostgreSQL major version (17, 18, or 19) and install from PGDG on Ubuntu 24.04
PG_MAJOR=17 # 17, 18, or 19
sudo apt-get update
sudo apt-get install -y --no-install-recommends ca-certificates curl gnupg
sudo install -d -m 0755 /usr/share/keyrings
sudo curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/keyrings/postgresql.asc
echo 'deb [signed-by=/usr/share/keyrings/postgresql.asc] https://apt.postgresql.org/pub/repos/apt noble-pgdg main' | sudo tee /etc/apt/sources.list.d/pgdg.list > /dev/null
sudo apt-get update
sudo apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}"

# 2. Download, verify, and install pg_lamina v0.2.0 for your PostgreSQL version and architecture (amd64 or arm64)
ARCH=$(dpkg --print-architecture)
VERSION=v0.2.0
TARBALL="pg_lamina-${VERSION}-pg${PG_MAJOR}-ubuntu24.04-${ARCH}.tar.gz"
BASE_URL="https://github.com/justusepostgres/pg_lamina/releases/download/${VERSION}"

curl -fsSLO "${BASE_URL}/${TARBALL}"
curl -fsSLO "${BASE_URL}/SHA256SUMS"
sha256sum --ignore-missing --check SHA256SUMS

tar -xzf "${TARBALL}"
sudo bash "pg_lamina-${VERSION}-pg${PG_MAJOR}-ubuntu24.04-${ARCH}/install.sh"
```

### Container Image & CloudNativePG

Multi-architecture **Linux (`amd64` and `arm64`) / PostgreSQL 17, 18, and 19** container images are built and verified by CI (formatting, compilation, integration tests, crash recovery, logical backup/restore, streaming replication/promotion, and container smoke tests) and published to GHCR on each release:

```text
ghcr.io/justusepostgres/pg_lamina:<version>-pg<17|18|19>
ghcr.io/justusepostgres/pg_lamina-standalone:<version>-pg<17|18|19>
```

Browse [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases) for published tags and immutable SHA-256 digests. In a CloudNativePG `Cluster`, set `spec.imageName` to the digest-pinned `pg_lamina` image on `amd64` or `arm64` nodes, then run `CREATE EXTENSION pg_lamina;` in each target database. For standard Docker (`POSTGRES_PASSWORD` / `POSTGRES_DB`), Docker Compose, Railway, Render, and Fly.io, use the `pg_lamina-standalone` image (which preloads `pg_lamina` and enables the extension automatically).

### One-Click Cloud & PaaS Deployment

Deploy `pg_lamina` in minutes on any cloud or PaaS using the ready-made templates in [`deploy/`](deploy/README.md) (all pre-configured with `shared_preload_libraries = 'pg_lamina'`, TLS, and `CREATE EXTENSION pg_lamina`):

| Platform | Deploy | Template |
| :--- | :--- | :--- |
| **AWS (EC2 + gp3 + S3)** | [![Launch Stack](https://s3.amazonaws.com/cloudformation-examples/cloudformation-launch-stack.png)](https://console.aws.amazon.com/cloudformation/home#/stacks/quickcreate?templateURL=https://raw.githubusercontent.com/justusepostgres/pg_lamina/main/deploy/aws/cloudformation.yaml&stackName=pg-lamina) | [`deploy/aws/cloudformation.yaml`](deploy/aws/cloudformation.yaml) |
| **Google Cloud (GCE + SSD + GCS)** | [![Open in Cloud Shell](https://gstatic.com/cloudssh/images/open-btn.svg)](https://shell.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https://github.com/justusepostgres/pg_lamina&cloudshell_working_dir=deploy/gcp) | [`deploy/gcp/`](deploy/gcp/main.tf) |
| **Microsoft Azure (VM + Premium SSD)** | `cd deploy/azure && terraform init && terraform apply` | [`deploy/azure/`](deploy/azure/main.tf) |
| **Any Kubernetes (EKS / GKE / AKS / OKE)** | `helm upgrade --install pg-lamina ./deploy/helm/pg-lamina` | [`deploy/helm/pg-lamina/`](deploy/helm/pg-lamina/Chart.yaml) |
| **Self-Hosted Supabase (PG 17)** | `docker compose -f docker-compose.yml -f docker-compose.override.yml up -d --build db` | [`deploy/supabase/`](deploy/supabase/README.md) |
| **Render** | [![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/justusepostgres/pg_lamina) | [`deploy/render/render.yaml`](deploy/render/render.yaml) |
| **Docker Compose / Railway / Fly.io** | `cd deploy/docker && docker compose up -d` | [`deploy/README.md`](deploy/README.md) |

See the [CloudNativePG deployment guide](infra/cnpg/README.md), [1-Click Deployment Guide](deploy/README.md), and [Releasing guide](RELEASING.md) for cluster manifests, backup/PITR configuration, and release verification.

> [!NOTE]
> Legacy pre-release `cache-*` and `topcount-*` images used the older SQL extension name `pg_analytics` and schema `analytics`; they are not interchangeable with versioned `pg_lamina` images.

### Build from Source

**Prerequisites:** PostgreSQL 17, 18, or 19 (with server development headers), Rust via [rustup](https://rustup.rs/) (version pinned in `rust-toolchain.toml`), a C/C++ toolchain, Clang/`libclang`, `pkg-config`, and OpenSSL development headers.

On Ubuntu 24.04 (with the PGDG `noble-pgdg` repository configured as shown above, setting `PG_MAJOR=17`, `18`, or `19`):

```sh
PG_MAJOR=17 # 17, 18, or 19
sudo apt-get install -y --no-install-recommends \
  "postgresql-${PG_MAJOR}" "postgresql-server-dev-${PG_MAJOR}" clang libclang-dev pkg-config libssl-dev build-essential
```

```sh
git clone https://github.com/justusepostgres/pg_lamina.git
cd pg_lamina

# Point to your PostgreSQL pg_config and select the matching Cargo feature (pg17, pg18, or pg19)
PG_MAJOR=17
export PGRX_PG_CONFIG_PATH="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"

cargo build --release --locked --no-default-features --features "pg${PG_MAJOR}"
PG_MAJOR="$PG_MAJOR" bash scripts/install-local.sh
```

If PostgreSQL's library and extension directories require elevated privileges:

```sh
sudo env PG_MAJOR="$PG_MAJOR" PGRX_PG_CONFIG_PATH="$PGRX_PG_CONFIG_PATH" bash scripts/install-local.sh
```

On macOS with Homebrew PostgreSQL (`postgresql@17`, `postgresql@18`, or `postgresql@19`):

```sh
export PG_MAJOR=17
export PGRX_PG_CONFIG_PATH="$(brew --prefix postgresql@${PG_MAJOR})/bin/pg_config"
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
```

---

## Configuration & Tuning

All settings are standard PostgreSQL session/transaction GUCs under the `lamina.*` prefix. Conversion settings are persisted on `lamina.tables` and reused automatically by `append_table`, `flush_table`, and `compact_table` (never rewriting existing segments until compacted); query and ingestion settings take effect immediately in the current session.

### Automatic Reconciliation

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.reconcile_interval_ms` | `1000` | Background auto-reconcile polling interval in milliseconds (`0`–`3600000`, `SIGHUP`). Requires `shared_preload_libraries = 'pg_lamina'`. Set `0` to disable background reconciliation and reconcile manually via `lamina.reconcile_table(...)` or `lamina.reconcile_all()`. |

### Native Engine Memory

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.block_cache_mb` | `0` (auto) | In-RAM cache of decompressed Format v2 column blocks held by the native engine worker (`-1` disables, `0` auto-sizes to 35% of effective RAM (host RAM, or the cgroup / container memory limit when lower) clamped to 256 MiB to 128 GiB; 20% between 3 and 6 GiB, and off under 3 GiB). Entries are keyed by file `(dev, ino, size, mtime)` plus block offset, so a rewritten part file misses instead of serving old bytes. Dictionary and token-index blocks are admitted on first read; column `.bin` / `.lbin` blocks use 2Q-style scan resistance (admitted on second read). The budget covers cached block payloads only: the scan-resistance ghost lists (up to ~32 MiB), resident part metadata, and blocks pinned by point lookups sit outside it. Requires `shared_preload_libraries = 'pg_lamina'`; changes take effect after a PostgreSQL restart. Never caches query results, and is empty after every restart. |

### Conversion: Storage & Encodings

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

### Conversion: Certified Segment Summaries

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

**Example: Sorted conversion with Bloom filters and certified summaries**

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

### Query Execution & Caching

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

**Example: Session tuning for an analytical workload (~2 GiB total budget)**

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

---

## Supported Types & Limitations

- **Supported PostgreSQL types:** `boolean`, `smallint`, `integer`, `bigint`, `double precision`, `text`, `varchar`, `char`, `date`, and `timestamp without time zone`.
- **Unsupported types:** `numeric`, `timestamptz`, arrays, domains, and infinite dates/timestamps (cast or transform prior to conversion).
- **Source tables:** Must be ordinary logged heap tables (partitioned, inherited, temporary, and unlogged tables are not supported). Conversion holds an exclusive lock until transaction end, preserves the source heap table on commit with statement-level change-tracking triggers (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`), and does not transfer indexes, constraints, triggers, defaults, or permissions into the analytical catalog.
- **Eventually consistent heap sync:** `INSERT`/`COPY` rows are flushed incrementally into new columnar parts; `UPDATE`, `DELETE`, and `TRUNCATE` trigger an atomic part rebuild on the next background reconciliation tick (or immediately via `lamina.reconcile_table`). Deleting a row from `lamina.tables` automatically drops the source triggers, delta table, and part files on commit.
- **Query interface:** SQL inside `lamina.query` follows DataFusion SQL semantics, is read-only, returns at most 10,000 rows per call (use aggregation or `LIMIT`), and currently requires a PostgreSQL superuser.

---

## Upgrading, Backup & Recovery

### Extension upgrades

To upgrade an existing `0.1.0` or `0.2.0` installation after installing the new library and SQL files:

```sql
ALTER EXTENSION pg_lamina UPDATE TO '0.3.0';
```

Restart PostgreSQL (or perform a rolling restart in CloudNativePG) so backends load the updated shared library. Existing converted segments remain readable without rewriting, and `append_table`, `compact_table`, and `attach_staging_table` work on upgraded tables.

### Backup & replication

Because `lamina.tables` and `lamina.segments` are extension-owned PostgreSQL tables registered via `pg_extension_config_dump`, and preserved heap tables plus `lamina._delta_<id>` delta tables are standard logged PostgreSQL tables, standard PostgreSQL tools (`pg_dump`/`pg_restore`, `pg_basebackup`, physical streaming replication, and Barman/CloudNativePG PITR) back up and replicate analytical and delta data natively. Install matching `pg_lamina` binaries on replicas and restore targets before restoring.

---

## Development & Testing

```sh
# Format and build
cargo fmt --all -- --check
bash scripts/cargo-local.sh build --release --locked
bash scripts/install-local.sh

# Start an isolated local PostgreSQL test cluster (PG_MAJOR=17 by default) and run integration + recovery suites
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
bash scripts/dev-cluster.sh stop
```

See [RELEASING.md](RELEASING.md) for container builds (`packaging/Dockerfile`) and release tagging.

---

## License

`pg_lamina` is licensed under the [MIT License](LICENSE).
