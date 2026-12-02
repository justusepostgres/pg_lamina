<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/pg-lamina-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/pg-lamina-logo.svg">
    <img alt="pg_lamina" src="assets/pg-lamina-logo.svg" width="520">
  </picture>
</p>

<p align="center">
  <strong>Columnar analytics inside PostgreSQL.</strong><br>
  Convert PostgreSQL heap tables into transactional Parquet segments and run vectorized analytical SQL directly from your PostgreSQL connection.
</p>

<p align="center">
  <a href="https://github.com/justusepostgres/pg_lamina/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/justusepostgres/pg_lamina/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/justusepostgres/pg_lamina/releases"><img alt="Releases" src="https://img.shields.io/github/v/release/justusepostgres/pg_lamina?include_prereleases&label=release"></a>
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/License-MIT-yellow.svg"></a>
  <img alt="PostgreSQL 17–19" src="https://img.shields.io/badge/PostgreSQL-17%20|%2018%20|%2019-336791">
  <img alt="Rust + DataFusion" src="https://img.shields.io/badge/Engine-Apache%20DataFusion-000000">
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="24">
  </a><br>
  <sub>A <a href="https://github.com/justusepostgres">justusepostgres</a> project</sub>
</p>

---

## Why pg_lamina?

`pg_lamina` brings OLAP-class columnar storage and vectorized query execution into PostgreSQL 17, 18, and 19 without introducing an external database, ETL pipeline, or separate storage engine to operate.

- **Native PostgreSQL storage & transactions** — Columnar Parquet segments are stored directly inside PostgreSQL (`lamina.segments`), so conversions, appends, and compactions are atomic (`COMMIT` / `ROLLBACK`), MVCC snapshot-isolated, WAL-logged, and compatible with `pg_dump`/`pg_restore`, streaming replication, and CloudNativePG failover/PITR.
- **Heap preservation, hybrid ingestion & compaction** — Converting a table keeps the source heap table intact and attaches automatic `AFTER INSERT` statement-trigger ingestion (`lamina.ingest_batch_rows`) alongside explicit batch appends (`lamina.append_table`) and global compaction (`lamina.compact_table`).
- **Vectorized execution via Apache DataFusion** — Analytical queries run on parallel Rust worker threads over Arrow batches, while the PostgreSQL backend safely services snapshot-consistent segment I/O.
- **Certified segment summaries & multi-tier caching** — Optional conversion-time summaries (exact distinct counts, frequency heavy hitters, ordered prefixes, grouped byte lengths, Parquet Bloom filters) and per-backend caches accelerate point lookups, top-K, and aggregations with automatic fallback to exact scans whenever bounds are inconclusive.
- **No external infrastructure** — Install the extension (or deploy the published CloudNativePG image) and query columnar tables from any PostgreSQL client.

---

## ClickBench Performance

Evaluated on the full **99,997,497-row, 105-column** ClickBench dataset on a 4-CPU Oracle ARM64 worker (five shuffled passes per engine, PostgreSQL 17.11, all 43 query results independently verified):

| Engine | Sum of 43 Warm Medians | Wins vs. ClickHouse | Wins vs. TimescaleDB | Median Ratio vs. ClickHouse | Storage Size |
| --- | ---: | ---: | ---: | ---: | ---: |
| **pg_lamina** | **41.17 s** | **27 / 43** | **43 / 43** | **0.422×** | 13.43 GB (763 segments) |
| ClickHouse | 90.42 s | — | — | 1.000× | 9.73 GB |
| TimescaleDB 2.31.0 (compressed) | 3,609.52 s | — | — | — | 73 compressed chunks |

<details>
<summary><strong>Benchmark methodology &amp; reproduction artifacts</strong></summary>

- Both `pg_lamina` and ClickHouse sorted on `(searchphrase, mobilephonemodel)`, with `pg_lamina` using conversion-time summaries configured in the published profile.
- On the first shuffled pass (OS page cache not reset), all 43 queries summed to **86.96 s** in `pg_lamina` and **95.87 s** in ClickHouse (median individual query ratio 1.64×).
- Sorted heap conversion took 143 minutes after heap and index preparation.
- Artifacts: [Runnable ClickBench profile](benchmarks/clickbench/profiles/README.md) · [Paired assessment JSON](benchmarks/research/q10-pair-runs-paired-three-engine-assessment-v1.json) · [Full 3-engine trial data](benchmarks/research/phrase-model-wide-43-oracle-100m-v1.json.gz) · [CNPG switchover verification](benchmarks/cnpg/q10-pair-runs-switchover-v1.json)

</details>

---

## Quick Start

Connect to PostgreSQL (17, 18, or 19) as a superuser and enable the extension:

```sql
CREATE EXTENSION pg_lamina;
```

### 1. Convert a table transactionally

Conversion reads an existing logged heap table into WAL-logged Parquet segments, preserves the source heap table on `COMMIT`, and attaches an `AFTER INSERT` ingestion trigger so subsequent heap inserts stay in sync. Use `ROLLBACK` to discard the conversion and leave the original heap untouched.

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

For range scans, ordered limits, and leading-key distinct summaries, convert in a defined sort order (ascending, `NULLS LAST`):

```sql
SELECT lamina.convert_table_sorted(
    'public.events_source',
    'events',
    ARRAY['occurred_at', 'event_id']
);
```

### 2. Ingest, append, and compact

New `INSERT` or `COPY` rows written to the preserved heap table are buffered into an internal delta table and visible immediately in `lamina.query(...)` (auto-flushing once buffered rows reach `lamina.ingest_batch_rows`, or on demand via `lamina.flush_table`):

```sql
-- Live inserts into the preserved heap table are immediately queryable without duplicates
INSERT INTO public.events_source VALUES
    (4, 'north', 30.0, '2026-01-03 08:30:00');

SELECT * FROM lamina.query('SELECT COUNT(*) AS row_count FROM events'); -- 4

-- Flush buffered delta rows into Parquet segments manually if desired
SELECT lamina.flush_table('events');
```

For ClickHouse-style batch loading, stage rows in a matching heap table and call `lamina.append_table(source, destination, cleanup)` (`'drop'`, `'truncate'`, or `'keep'`), then periodically compact small or overlapping segments into 131,072-row sorted segments with rebuilt whole-table summaries:

```sql
CREATE TABLE public.events_batch (LIKE public.events_source);
INSERT INTO public.events_batch VALUES (5, 'south', 50.0, '2026-01-04 12:00:00');

-- Append batch using stored sort_keys, encodings, and vocabularies, then drop staging table
SELECT lamina.append_table('public.events_batch', 'events', 'drop');

-- Merge small/overlapping segments and rebuild whole-table summaries
SELECT lamina.compact_table('events');
```

Use `lamina.attach_staging_table(source, destination)` and `lamina.detach_staging_table(source, destination)` to manage automatic statement-trigger ingestion on any schema-compatible staging table.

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
```

Browse [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases) for published tags and immutable SHA-256 digests. In a CloudNativePG `Cluster`, set `spec.imageName` to the digest-pinned image on `amd64` or `arm64` nodes, then run `CREATE EXTENSION pg_lamina;` in each target database.

See the [CloudNativePG deployment guide](infra/cnpg/README.md) and [Releasing guide](RELEASING.md) for cluster manifests, backup/PITR configuration, and release verification.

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

### Automatic Ingestion

| Setting | Default | Description |
| --- | --- | --- |
| `lamina.ingest_batch_rows` | `131072` | Delta row threshold for automatic statement-trigger flushing (`-1`–`2147483647`). Set `0` to flush every non-empty `INSERT`/`COPY` immediately into Parquet segments, or `-1` to buffer in the delta table until `lamina.flush_table` or `lamina.compact_table`. |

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
- **Source tables:** Must be ordinary logged heap tables (partitioned, inherited, temporary, and unlogged tables are not supported). Conversion holds an exclusive lock until transaction end, preserves the source heap table on commit with an `AFTER INSERT` ingestion trigger, and does not transfer indexes, constraints, triggers, defaults, or permissions into the analytical catalog.
- **Append-only analytical tables:** New rows are ingested via `INSERT`/`COPY` on the preserved/attached heap table, `lamina.append_table`, and `lamina.flush_table`. `UPDATE` and `DELETE` on converted tables (or on the preserved heap table) are not replicated to columnar segments.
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
