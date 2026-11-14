<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/pg-lamina-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/pg-lamina-logo.svg">
    <img alt="pg_lamina" src="assets/pg-lamina-logo.svg" width="520">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="28">
  </a><br>
  <sub>A justusepostgres project</sub>
</p>

# pg_lamina

Columnar analytics for PostgreSQL. Convert existing tables into columnar storage
and run analytical SQL from your PostgreSQL connection.

## Install

### Build from source

You need PostgreSQL 17 with development headers, Rust installed through
[rustup](https://rustup.rs/), a C/C++ build toolchain, Clang/libclang, pkg-config,
and OpenSSL development libraries. The repository selects its Rust toolchain
through `rust-toolchain.toml` and pins dependencies in `Cargo.lock`.

```sh
git clone https://github.com/justusepostgres/pg_lamina.git
cd pg_lamina

# Use the pg_config belonging to your PostgreSQL 17 installation.
export PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/17/bin/pg_config

cargo build --release --locked
bash scripts/install-local.sh
```

The install command needs write access to PostgreSQL's library and extension
folders. If those folders require administrator privileges, run the install step
with `sudo`, explicitly passing the selected PostgreSQL installation:

```sh
sudo env PGRX_PG_CONFIG_PATH="$PGRX_PG_CONFIG_PATH" bash scripts/install-local.sh
```

On macOS with Homebrew PostgreSQL 17, use these settings before building:

```sh
export PGRX_PG_CONFIG_PATH="$(brew --prefix postgresql@17)/bin/pg_config"
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
```

Connect to your database as a PostgreSQL superuser and enable the extension:

```sql
CREATE EXTENSION pg_analytics;
```

The project is named **pg_lamina**; its SQL extension name is `pg_analytics`,
and its functions are in the `analytics` schema. Install it in each database
where you want to use it. The current API requires a superuser.

### CloudNativePG

An ARM64 PostgreSQL 17 image is available in the repository's GHCR package:

```text
ghcr.io/justusepostgres/pg_lamina:17.11-cache-35e68b71@sha256:48c4dc9135f0e9f022f2366ae7c206ffc21c37c45dfb3a4d7aba5682bf3d16f1
```

Set your CloudNativePG Cluster's `spec.imageName` to this image. The package is
private, so configure `spec.imagePullSecrets` with a registry credential that has
pull access. Schedule the cluster on ARM64 nodes, and enable `pg_analytics` in
your database after deployment.

See the [CloudNativePG deployment guide](infra/cnpg/README.md) for configuration
and upgrade details. The repository's cluster manifest includes test-environment
settings; adapt its namespace, storage, scheduling, and backup configuration to
your cluster.

## Convert an existing table

Conversion replaces the source table with an analytical table. It holds an
exclusive lock until the transaction ends, so schedule it during a maintenance
window. Allow disk space for the source, the converted data, and WAL during the
operation.

```sql
-- Example source table; use your existing table in its place.
CREATE TABLE public.events_source (
    event_id bigint,
    region text,
    amount double precision,
    occurred_at timestamp
);

INSERT INTO public.events_source VALUES
    (1, 'west', 25.0, '2026-01-01 10:00:00'),
    (2, 'east', 40.0, '2026-01-01 11:00:00'),
    (3, 'west', 15.0, '2026-01-02 09:00:00');

BEGIN;

SELECT analytics.convert_table('public.events_source', 'events');

-- Check the converted data before committing.
SELECT * FROM analytics.query('SELECT COUNT(*) AS row_count FROM events');

COMMIT;
```

After commit, `public.events_source` no longer exists. Use `ROLLBACK` instead of
`COMMIT` to discard the conversion and retain the source table.

The destination name, `events`, belongs to the analytical catalog; it is not a
PostgreSQL relation. Access it through `analytics.query`, rather than directly
with `SELECT ... FROM events` in PostgreSQL. Destination names must be lowercase
ASCII identifiers of at most 63 bytes.

## Query your data

Pass analytical SQL to `analytics.query`. Each result row is returned as JSONB.

```sql
SELECT * FROM analytics.query($$
    SELECT region, COUNT(*) AS event_count, SUM(amount) AS total
    FROM events
    GROUP BY region
    ORDER BY total DESC
$$);
```

You can filter, aggregate, and join converted tables. Analytical SQL follows
DataFusion SQL semantics, which can differ from PostgreSQL SQL. Queries are
read-only and return at most 10,000 rows; use aggregation or `LIMIT` for larger
result sets.

List converted tables:

```sql
SELECT name, row_count, created_at
FROM analytics.tables
ORDER BY name;
```

Inspect a query plan:

```sql
SELECT * FROM analytics.query($$
    EXPLAIN SELECT region, SUM(amount) FROM events GROUP BY region
$$);
```

## Configure conversion and queries

For a table that benefits from a known sort order, use sorted conversion instead
of `convert_table`:

```sql
SELECT analytics.convert_table_sorted(
    'public.raw_events',
    'ordered_events',
    ARRAY['occurred_at', 'event_id']
);
```

Sort keys are exact source column names. Sorting is ascending with nulls last.
Sorted conversion also replaces the source table and may require extra time and
temporary disk space.

Choose compression before converting a table:

```sql
SET analytics.storage_compression = 'zstd'; -- default; 'lz4' is also supported
SET analytics.column_compression = '{"region":"lz4"}'; -- optional overrides
```

Compression changes apply to new conversions. They do not rewrite existing data.
Use `RESET analytics.column_compression` to clear column overrides.

Set the tracked execution-memory budget for subsequent queries in your session:

```sql
SET analytics.memory_limit_mb = 2048;
```

The default is 256 MiB. This controls the analytical execution pool, not total
PostgreSQL process memory; account separately for PostgreSQL, caches, and output.

## Supported data and migration behavior

- Supported types: `boolean`, `smallint`, `integer`, `bigint`, `double precision`,
  `text`, `varchar`, `char`, `date`, and `timestamp without time zone`.
- `numeric`, `timestamptz`, arrays, domains, and infinite dates/timestamps are not
  supported. Convert unsupported columns explicitly before migration.
- Sources must be ordinary logged heap tables. Partitioned, inherited,
  temporary, and unlogged tables are not supported.
- Conversion does not transfer indexes, constraints, triggers, permissions, or
  defaults. Dependencies that prevent dropping the source cause conversion to
  fail and roll back.
- Converted tables are read-only through the public API. Inserts, updates, and
  deletes are not currently available for analytical tables.

## Upgrade and back up

For an existing 0.1.0 installation, install the updated library and SQL files,
then update the extension in each database:

```sql
ALTER EXTENSION pg_analytics UPDATE TO '0.2.0';
```

The SQL upgrade adds sorted conversion without rewriting existing converted
data. When replacing a loaded library, restart the affected PostgreSQL instances
or follow your cluster's rolling-upgrade procedure so backends use the new binary.

Use PostgreSQL backup and restore tools for converted data. Install compatible
extension files on restore targets and replicas before using them. For
CloudNativePG backup and recovery setup, see the
[deployment guide](infra/cnpg/README.md).
