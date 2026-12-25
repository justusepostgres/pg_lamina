---
title: Installation
description: Install pg_lamina from Ubuntu 24.04 prebuilt packages, multi-arch CloudNativePG container images, or build from source for PostgreSQL 17, 18, and 19.
---

Use matching v0.4.1 binaries and SQL files for the native engine. Choose the release archive for your PostgreSQL major version and architecture, or [build from source](#build-from-source).

## Ubuntu 24.04 Prebuilt Package (PostgreSQL 17, 18, 19 · amd64 & arm64)

Prebuilt tarballs for Ubuntu 24.04 (`noble`) across **PostgreSQL 17, 18, and 19** on both `x86_64` (`amd64`) and `aarch64` (`arm64`) use the naming scheme below. Check the assets on [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases/tag/v0.4.1):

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

## Container Image & CloudNativePG

Multi-architecture **Linux (`amd64` and `arm64`) / PostgreSQL 17, 18, and 19** container images are built and verified by CI (compilation, native SQL integration, local crash recovery, and image smoke tests) and published to GHCR on each release:

```text
ghcr.io/justusepostgres/pg_lamina:<version>-pg<17|18|19>
ghcr.io/justusepostgres/pg_lamina-standalone:<version>-pg<17|18|19>
```

Browse [GitHub Releases](https://github.com/justusepostgres/pg_lamina/releases) for published tags and immutable SHA-256 digests. In a CloudNativePG `Cluster`, set `spec.imageName` to the digest-pinned `pg_lamina` image on `amd64` or `arm64` nodes, then run `CREATE EXTENSION pg_lamina;` in each target database. For standard Docker (`POSTGRES_PASSWORD` / `POSTGRES_DB`), Docker Compose, Railway, Render, and Fly.io, use the `pg_lamina-standalone` image (which preloads `pg_lamina` and enables the extension automatically).

## One-Click Cloud & PaaS Deployment

Deploy `pg_lamina` in minutes on any cloud or PaaS using the ready-made templates in [`deploy/`](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/README.md). Every template pre-configures `shared_preload_libraries = 'pg_lamina'`, TLS, and `CREATE EXTENSION pg_lamina`.

| Platform | Deploy | Template |
| :--- | :--- | :--- |
| **AWS (EC2 + gp3 + S3)** | [Launch CloudFormation Stack](https://console.aws.amazon.com/cloudformation/home#/stacks/quickcreate?templateURL=https://raw.githubusercontent.com/justusepostgres/pg_lamina/main/deploy/aws/cloudformation.yaml&stackName=pg-lamina) | [`deploy/aws/cloudformation.yaml`](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/aws/cloudformation.yaml) |
| **Google Cloud (GCE + SSD + GCS)** | [Open in Google Cloud Shell](https://shell.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https://github.com/justusepostgres/pg_lamina&cloudshell_working_dir=deploy/gcp) | [`deploy/gcp/`](https://github.com/justusepostgres/pg_lamina/tree/main/deploy/gcp) |
| **Microsoft Azure (VM + Premium SSD)** | `cd deploy/azure && terraform init && terraform apply` | [`deploy/azure/`](https://github.com/justusepostgres/pg_lamina/tree/main/deploy/azure) |
| **Any Kubernetes (EKS / GKE / AKS / OKE)** | `helm upgrade --install pg-lamina ./deploy/helm/pg-lamina` | [`deploy/helm/pg-lamina/`](https://github.com/justusepostgres/pg_lamina/tree/main/deploy/helm/pg-lamina) |
| **Self-Hosted Supabase (PG 17)** | `docker compose -f docker-compose.yml -f docker-compose.override.yml up -d --build db` | [`deploy/supabase/`](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/supabase/README.md) |
| **Render** | [Deploy to Render](https://render.com/deploy?repo=https://github.com/justusepostgres/pg_lamina) | [`deploy/render/render.yaml`](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/render/render.yaml) |
| **Docker Compose / Railway / Fly.io** | `cd deploy/docker && docker compose up -d` | [`deploy/README.md`](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/README.md) |

See the [CloudNativePG deployment guide](https://github.com/justusepostgres/pg_lamina/blob/main/infra/cnpg/README.md), [1-Click Deployment Guide](https://github.com/justusepostgres/pg_lamina/blob/main/deploy/README.md), and [Releasing guide](https://github.com/justusepostgres/pg_lamina/blob/main/RELEASING.md) in the repository for cluster manifests, deployment templates, and release verification. Note that Format v2 (`0.4.x`) part files under `$PGDATA/pg_lamina/` are not WAL-logged, so WAL-based streaming replication, WAL PITR, and online physical backups during concurrent columnar writes are unsupported (see [Operations & Development](../operations/)).

## Build from Source

**Prerequisites:** PostgreSQL 17, 18, or 19 (with server development headers), Rust via [rustup](https://rustup.rs/) (version pinned in `rust-toolchain.toml`, currently Rust `1.99.1`), a C/C++ toolchain, Clang/`libclang`, `pkg-config`, and OpenSSL development headers.

On Ubuntu 24.04 (with the PGDG `noble-pgdg` repository configured as shown above, setting `PG_MAJOR=17`, `18`, or `19`):

```sh
PG_MAJOR=17 # 17, 18, or 19
sudo apt-get install -y --no-install-recommends \
  "postgresql-${PG_MAJOR}" "postgresql-server-dev-${PG_MAJOR}" clang libclang-dev pkg-config libssl-dev build-essential
```

```sh
git clone --branch v0.4.1 https://github.com/justusepostgres/pg_lamina.git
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

### macOS (Homebrew PostgreSQL 17, 18, or 19)

```sh
export PG_MAJOR=17
export PGRX_PG_CONFIG_PATH="$(brew --prefix postgresql@${PG_MAJOR})/bin/pg_config"
export LIBCLANG_PATH=/Library/Developer/CommandLineTools/usr/lib
```
