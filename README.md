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
- **Formally Verified Pure-Rust Core** — Wire formats, codecs, zone-map and primary-key pruning, overflow-checked aggregation kernels, and transaction-protocol invariants in [`crates/lamina_core`](crates/lamina_core/) are formally verified with [Verus](https://github.com/verus-lang/verus) (`bash scripts/verify-verus.sh`, zero `admit`/`assume`).
- **No external infrastructure** — Install the extension and query columnar tables directly from any PostgreSQL client (`lamina.query(...)`).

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

When `shared_preload_libraries = 'pg_lamina'` is enabled, the `pg_lamina reconciler` background worker polls every `lamina.reconcile_interval_ms` (default `1000` ms) and reconciles dirty heap-backed tables automatically using non-blocking lock acquisition (`ConditionalLockRelationOid` and `FOR UPDATE SKIP LOCKED` / `SkipImmediate`), skipping tables held by active user transactions and retrying on the next interval. On the OLTP write path, statement-level triggers (`handle_ingest_trigger`) acquire blocking `FOR UPDATE` row locks on `lamina.tables` and `lamina.sync_state` (in canonical `source -> lamina.tables -> lamina.sync_state` lock order) to prevent lost updates, so concurrent OLTP writes to the same linked heap serialize and block while `reconcile_table`, `compact_table`, `append_table`, or a background reconciliation tick holds those locks:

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

-- Merge/compact committed parts (preserving append_table and Parquet rows) into clean part(s)
SELECT lamina.compact_table('events');
```

### 3. Query and profile

Analytical tables live in the `lamina` catalog (or can be exposed as typed PostgreSQL foreign tables via `lamina.create_foreign_table(...)`). Run read-only analytical `SELECT` queries through `lamina.query`, which returns `SETOF jsonb` (capped at 10,000 rows per call):

```sql
SELECT * FROM lamina.query($$
    SELECT region, COUNT(*) AS event_count, SUM(amount) AS total
    FROM events
    GROUP BY region
    ORDER BY total DESC
$$);
```

#### ClickHouse SQL dialect (`lamina.sql_dialect`)

`lamina.query(...)` defaults to **ClickHouse SQL dialect** (`SET lamina.sql_dialect = 'clickhouse'`), enabling idiomatic OLAP queries while preserving PostgreSQL syntax via `SET lamina.sql_dialect = 'postgres'`:

```sql
SELECT * FROM lamina.query($$
    SELECT
        toStartOfHour(occurred_at) AS hour,
        region,
        count()                    AS events,
        countIf(amount > 20)       AS large_events,
        uniq(event_id)             AS approx_unique,
        quantile(0.95)(amount)     AS p95_amount,
        argMax(event_id, amount)   AS top_event
    FROM events
    PREWHERE notEmpty(region)
    GROUP BY ALL
    WITH TOTALS
    ORDER BY hour ASC, events DESC
    LIMIT 5 BY hour
$$);

-- Switch to PostgreSQL semantics (integer division, char length, PG NULL ordering)
SET lamina.sql_dialect = 'postgres';
```

Supported ClickHouse features include:
- **Clauses & syntax:** `PREWHERE`, `GROUP BY ALL`, `ORDER BY ALL`, `WITH TOTALS`, `ROLLUP`, `LIMIT n BY ...`, `LIMIT offset, count`, `SETTINGS ...`, `FORMAT ...`, and `NULLS LAST` default ordering.
- **Aggregates & sketches:** `count()`, `countIf` / `sumIf` / `avgIf` / `uniqIf` (`-If` combinator & `FILTER`), `uniq` / `uniqCombined` / `uniqHLL12` (HyperLogLog), `uniqExact`, `quantile(p)(x)` / `median` (reservoir sampling), `quantileExact`, `any` / `anyLast`, `argMin` / `argMax`, `stddevPop` / `stddevSamp` / `varPop` / `varSamp`.
- **Temporal & scalar functions:** `toStartOfSecond/Minute/FiveMinutes/TenMinutes/FifteenMinutes/Hour/Day/Week/Month/Quarter/Year/Interval`, `toMonday`, `toYYYYMM`, `toYYYYMMDD`, `toDate`, `toDateTime`, `dateDiff`, `addDays` / `subtractHours`, `empty` / `notEmpty`, `length` (bytes) / `lengthUTF8`, `multiIf`, URL functions (`domain`, `domainWithoutWWW`, `path`, `queryString`), regex (`match`, `extract`, `replaceRegexpAll`), and float `/` division.
- **Full OLAP SQL:** `INNER` / `LEFT` Hash `JOIN`, window functions (`OVER (...)`, `row_number`, `rank`, `dense_rank`, `lag`, `lead`, `first_value`, `last_value`, windowed aggregates), CTEs, subqueries, and `UNION [ALL]`.

Inspect catalog metadata, query plans, and execution telemetry (`execution_mode` reports `"bgworker"` or `"in_process"`):

```sql
-- List converted tables
SELECT name, row_count, created_at FROM lamina.tables ORDER BY name;

-- Inspect execution path (fast_path vs generic), partition/granule pruning, and projection usage
SELECT * FROM lamina.explain('SELECT region, count() FROM events GROUP BY region');

-- Profile timing, execution_mode ('bgworker' or 'in_process'), and output rows
SELECT lamina.profile_query('SELECT region, COUNT(*) FROM events GROUP BY region');
```

---

## Installation

### Ubuntu 24.04 Prebuilt Package (PostgreSQL 17, 18, 19 · amd64 & arm64)

Prebuilt tarballs for Ubuntu 24.04 (`noble`) across **PostgreSQL 17, 18, and 19** on both `x86_64` (`amd64`) and `aarch64` (`arm64`) are published on [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases/tag/v0.4.1):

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

# 2. Download, verify, and install pg_lamina v0.4.1 for your PostgreSQL version and architecture (amd64 or arm64)
ARCH=$(dpkg --print-architecture)
VERSION=v0.4.1
TARBALL="pg_lamina-${VERSION}-pg${PG_MAJOR}-ubuntu24.04-${ARCH}.tar.gz"
BASE_URL="https://github.com/justusepostgres/pg_lamina/releases/download/${VERSION}"

curl -fsSLO "${BASE_URL}/${TARBALL}"
curl -fsSLO "${BASE_URL}/SHA256SUMS"
sha256sum --ignore-missing --check SHA256SUMS

tar -xzf "${TARBALL}"
sudo bash "pg_lamina-${VERSION}-pg${PG_MAJOR}-ubuntu24.04-${ARCH}/install.sh"
```

### Container Image & CloudNativePG

Multi-architecture **Linux (`amd64` and `arm64`) / PostgreSQL 17, 18, and 19** container images are built and verified by CI (Verus formal verification on `lamina_core`, formatting, compilation, Rust unit tests, native SQL integration tests, `0.4.0 -> 0.4.1` and `0.3.1 -> 0.4.0 -> 0.4.1` upgrade tests, single-node immediate-stop crash recovery on the same `$PGDATA`, and tarball/container smoke tests — CI does not test streaming replication/promotion, WAL PITR, or logical `pg_dump`/`pg_restore`) and published to GHCR on each release:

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

See the [CloudNativePG deployment guide](infra/cnpg/README.md), [1-Click Deployment Guide](deploy/README.md), and [Releasing guide](RELEASING.md) for cluster manifests, deployment templates, and release verification. Note that Format v2 (`0.4.x`) part files under `$PGDATA/pg_lamina/` are not WAL-logged, so WAL-based streaming replication, WAL PITR, and online physical backups during concurrent columnar writes are unsupported (see [Backup & replication](#backup--replication)).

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

`pg_lamina` v0.4.1 exposes five standard PostgreSQL GUC parameters under the `lamina.*` prefix:

| Setting | Default | Context | Description |
| --- | --- | --- | --- |
| `lamina.reconcile_interval_ms` | `1000` | `SIGHUP` | Background auto-reconcile polling interval in milliseconds (`0`–`3600000`). Requires `shared_preload_libraries = 'pg_lamina'`. Set `0` to pause background reconciliation (reload via `pg_reload_conf()`). |
| `lamina.storage_compression` | `zstd` | `USERSET` | Compression codec for newly written Format v2 parts: `zstd` (compact storage) or `lz4` (fast decode). |
| `lamina.storage_format` | `auto` | `USERSET` | Storage format for new tables (`auto` or `v2`; Format `v1` was removed in 0.4.0 and is rejected). |
| `lamina.query_workers` | `0` | `USERSET` | Worker threads per analytical query (`0`–`256`; `0` auto-detects available CPU cores up to `256`). |
| `lamina.block_cache_mb` | `0` (auto) | `POSTMASTER` | In-RAM cache of decompressed Format v2 column blocks held by the native engine worker (`-1` disables, `0` auto-sizes to 35% of effective RAM clamped to 256 MiB–128 GiB; 20% between 3–6 GiB, off under 3 GiB). Requires `shared_preload_libraries = 'pg_lamina'`. |

**Example: Session and reloadable configuration**

```sql
-- Reload background reconciler interval without restarting PostgreSQL
ALTER SYSTEM SET lamina.reconcile_interval_ms = 250;
SELECT pg_reload_conf();

-- Per-transaction or per-session storage codec and query parallelism
BEGIN;
SET LOCAL lamina.storage_compression = 'lz4';
SELECT lamina.convert_table('public.events_source', 'events_lz4');
COMMIT;

SET lamina.query_workers = 4;
```

---

## Supported Types & Limitations

- **Supported PostgreSQL scalar types (10):** `boolean`, `smallint`, `integer`, `bigint`, `double precision`, `text`, `varchar`, `char(N)` (`bpchar`), `date`, and `timestamp without time zone`.
- **Unsupported types:** `numeric`, `timestamptz`, `bytea`, arrays (e.g. `text[]`), `jsonb`, domains, and infinite dates/timestamps (cast or transform prior to conversion).
- **OTLP scope:** Relational and Parquet-ingested OTLP telemetry tables using the 10 supported scalar types work natively; embedded OTLP gRPC/HTTP listeners (`4317`/`4318`) and OTLP-specific catalog tables/functions are out of scope.
- **Source tables:** Must be ordinary logged heap tables (partitioned, inherited, temporary, and unlogged tables are not supported). Conversion holds an exclusive lock until transaction end, preserves the source heap table on commit with statement-level change-tracking triggers (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`), and does not transfer indexes, constraints, triggers, defaults, or permissions into the analytical catalog.
- **Eventually consistent heap sync:** `INSERT`/`COPY` rows are buffered in `lamina._delta_<id>` and flushed incrementally into new columnar parts; `UPDATE`, `DELETE`, and `TRUNCATE` trigger an atomic part rebuild on the next background reconciliation tick (or immediately via `lamina.reconcile_table`). Dropping the linked source heap table detaches `source_relid` and cleans up `_delta_<id>` while keeping committed parts queryable. Deleting a row from `lamina.tables` automatically drops source triggers, `_delta_<id>`, and part files on commit.
- **Transaction isolation (`READ COMMITTED` required):** `lamina.query`, `lamina.profile_query`, `lamina.convert_table`, `lamina.convert_table_sorted`, `lamina.append_table`, `lamina.reconcile_table`, `lamina.flush_table`, `lamina.compact_table`, and `lamina.reconcile_all` require `READ COMMITTED` transaction isolation and reject `REPEATABLE READ` or `SERIALIZABLE` with `"pg_lamina requires READ COMMITTED transaction isolation; REPEATABLE READ and SERIALIZABLE are not supported"`. Normal OLTP `INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` triggers and `DROP`/`ALTER TABLE` DDL hooks on linked source heap tables continue to operate safely under `REPEATABLE READ` and `SERIALIZABLE`.
- **Query interface & SQL limits:** `lamina.query` and `lamina.profile_query` accept only a single read-only `SELECT` statement over a single `lamina` table, return at most `10,000` rows per call (even with explicit `LIMIT`), and require a PostgreSQL superuser. Supported aggregates are `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM` (raising an error on `bigint` overflow), `AVG`, `MIN`, and `MAX`. Arithmetic expressions of the form `col + const` / `col - const` on `smallint` and `integer` columns widen to 64-bit `bigint` (`i64`) rather than overflowing 16-bit `smallint` or 32-bit `int4` (whereas `bigint` arithmetic raises `"integer out of range"` on `i64` overflow). Unsupported constructs (`JOIN`, CTE `WITH`, subqueries, `UNION`, `DISTINCT`, window functions, `ROLLUP`/`CUBE`/`GROUPING SETS`, ordered-set aggregates such as `percentile_cont(...) WITHIN GROUP`, `TABLESAMPLE` failing with `"TABLESAMPLE is not supported by the native v2 executor"`, table column alias lists `FROM t AS alias(col, ...)` failing with `"table column alias lists (FROM t AS alias(col, ...)) are not supported by the native v2 executor"`, `ILIKE`, `~`, `EXPLAIN`, and `LIKE` `_`/`ESCAPE`) fail with explicit errors.

---

## Upgrading, Backup & Recovery

### Extension upgrades

To upgrade an existing `0.3.1` or `0.4.0` installation after installing the `0.4.1` shared library and SQL files:

```sql
-- From 0.3.1:
ALTER EXTENSION pg_lamina UPDATE TO '0.4.0';
ALTER EXTENSION pg_lamina UPDATE TO '0.4.1';

-- Or from 0.4.0 (or to the installed default version 0.4.1):
ALTER EXTENSION pg_lamina UPDATE TO '0.4.1';
```

Restart PostgreSQL (or perform a rolling restart in CloudNativePG) so backends load the updated shared library. Legacy `0.3.x` CSV/TSV and staging table APIs (`attach_staging_table`, `ingest_csv`, `ingest_tsv`) and Format v1 storage were removed in `0.4.0`.

Upgrading from `0.3.1` preserves pre-existing `format_version = 1` rows in `lamina.tables` and `lamina.segments`. Any `lamina.query`, `lamina.profile_query`, `lamina.append_table`, `lamina.reconcile_table`, `lamina.flush_table`, or `lamina.compact_table` call targeting a `format_version = 1` table fails with `"table '<name>' uses legacy Format v1 (0.3.x, format_version = 1), which was removed in 0.4.0 and cannot be queried or updated in 0.4.x; delete it from lamina.tables and re-convert from the source heap table (lamina.convert_table) or re-ingest from Parquet (lamina.ingest_parquet) as Format v2"`. OLTP writes on upgraded v1 source heap tables emit a non-blocking `WARNING` without failing production DML, and `lamina.reconcile_all()` skips v1 tables cleanly. To migrate or clean up upgraded v1 entries:

```sql
DELETE FROM lamina.tables WHERE format_version = 1;
-- Then re-convert heap tables with lamina.convert_table(...) / lamina.convert_table_sorted(...)
-- or re-ingest Parquet files with lamina.ingest_parquet(...).
```

### Backup & replication

`lamina.tables`, `lamina.parts`, and `lamina.sync_state` are extension-owned PostgreSQL tables registered via `pg_extension_config_dump`, while preserved heap tables and `lamina._delta_<id>` buffers are standard logged PostgreSQL tables. Format v2 columnar part directories live under `$PGDATA/pg_lamina/<db_oid>/<table_id>/<part_id>_g<gen>` and are written via POSIX file I/O **without PostgreSQL WAL logging**.

- **Supported:** Offline/cold physical backups of the complete `$PGDATA` directory (including `$PGDATA/pg_lamina/`) with PostgreSQL shut down, and single-node immediate-stop (`pg_ctl -m immediate`) crash recovery on the same `$PGDATA` directory.
- **Unsupported:**
  - **WAL-based streaming replication / hot standbys:** WAL replicates `lamina.parts` catalog rows without `$PGDATA/pg_lamina/` part bytes. Querying a missing part on a recovery standby fails with an explicit recovery error advising to restore the full `$PGDATA` directory (including `$PGDATA/pg_lamina/`) or promote/rebuild on the primary.
  - **WAL-based PITR and online physical basebackups (`pg_basebackup`, Barman, CloudNativePG) during concurrent columnar writes:** Because part files are not WAL-logged, WAL replay or non-quiesced online copies can leave `lamina.parts` referencing missing part files.
  - **Standalone `pg_dump` / `pg_restore` (logical backup/restore):** `pg_extension_config_dump` dumps catalog metadata only, omits `$PGDATA/pg_lamina/` part files, and assigns new database and relation OIDs (`source_relid`) on restore. Same-cluster restores into a different database are guarded by `db_oid` checks so a restored catalog cannot read or retire another database's part directories.
- **Missing-part recovery:**
  - For **non-appended** heap-backed parts whose linked source heap is still live (`source_relid` matches `source_name`), run `lamina.reconcile_table('<name>')` or `lamina.compact_table('<name>')` to rebuild missing parts from the source heap.
  - For `is_appended` parts (added via `lamina.append_table`, which cannot be reconstructed from the linked heap), Parquet-ingested tables, or tables with a missing or stale `source_relid` (e.g., after `pg_dump`/`pg_restore` or `DROP TABLE`), restore `$PGDATA/pg_lamina/` from an offline physical backup, or run `DELETE FROM lamina.tables WHERE name = '<name>';` and re-convert/re-ingest.

---

## Development & Testing

```sh
# Format and verify formal proofs (crates/lamina_core)
cargo fmt --all -- --check
bash scripts/verify-verus.sh

# Build and install locally
bash scripts/cargo-local.sh build --release --locked
bash scripts/install-local.sh

# Start an isolated local PostgreSQL test cluster (PG_MAJOR=17 by default) and run unit, integration, recovery, and tiered E2E suites
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
bash scripts/run-e2e-verus.sh --tier all
bash scripts/dev-cluster.sh stop
```

See [RELEASING.md](RELEASING.md) for container builds (`packaging/Dockerfile`) and release tagging.

---

## License

`pg_lamina` is licensed under the [MIT License](LICENSE).
