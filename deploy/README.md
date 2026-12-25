# 1-Click Cloud & PaaS Deployment for `pg_lamina`

Every template in this directory provisions PostgreSQL (17, 18, or 19) with **`pg_lamina` pre-installed**, **`shared_preload_libraries = 'pg_lamina'`** enabled (so the persistent native SIMD background worker starts automatically), and **`CREATE EXTENSION pg_lamina`** initialized in the `analytics` database.

---

## Quick Matrix

| Target | Template | Best For |
| :--- | :--- | :--- |
| **Local / Single Host (Docker)** | [`docker/docker-compose.yml`](docker/docker-compose.yml) | Local dev, quick benchmarks, single-host Docker |
| **AWS (EC2 + gp3 + S3)** | [`aws/cloudformation.yaml`](aws/cloudformation.yaml) | 1-click AWS Console Launch Stack (amd64 `c7a`/`c6a` or Graviton `c8g`) |
| **Google Cloud (GCE + SSD + GCS)** | [`gcp/`](gcp/main.tf) | 1-click Cloud Shell / Terraform on GCP |
| **Microsoft Azure (VM + Premium SSD + Blob)** | [`azure/`](azure/main.tf) | 1-click Azure Cloud Shell / Terraform on Azure |
| **Any Kubernetes (EKS / GKE / AKS / OKE)** | [`helm/pg-lamina/`](helm/pg-lamina/Chart.yaml) | CloudNativePG deployment (WAL/Barman applies to standard PG tables / legacy `0.3.x`; Format v2 requires offline `$PGDATA` backups) |
| **Self-Hosted Supabase (PG 17)** | [`supabase/`](supabase/README.md) | Drop-in `supabase/postgres` image + Compose override + RPC pattern |
| **Railway** | [`railway/railway.toml`](railway/railway.toml) | Instant developer PaaS deployment |
| **Render** | [`render/render.yaml`](render/render.yaml) | 1-click Render Blueprint (private service + SSD) |
| **Fly.io** | [`fly/fly.toml`](fly/fly.toml) | Global edge / WireGuard private deployment |

---

## 1. Docker / Docker Compose (30 seconds)

```sh
cd deploy/docker
POSTGRES_PASSWORD="change_me_strong_password" docker compose up -d
```

Connect and verify:

```sh
psql "postgresql://postgres:change_me_strong_password@127.0.0.1:5432/analytics" \
  -c "SELECT extversion FROM pg_extension WHERE extname = 'pg_lamina';"
```

---

## 2. AWS 1-Click (CloudFormation)

Once `deploy/aws/cloudformation.yaml` is pushed to `main` (or a release tag), anyone can launch directly in the AWS Console:

[![Launch Stack](https://s3.amazonaws.com/cloudformation-examples/cloudformation-launch-stack.png)](https://console.aws.amazon.com/cloudformation/home#/stacks/quickcreate?templateURL=https://raw.githubusercontent.com/justusepostgres/pg_lamina/main/deploy/aws/cloudformation.yaml&stackName=pg-lamina)

Or deploy via AWS CLI:

```sh
aws cloudformation deploy \
  --stack-name pg-lamina \
  --template-file deploy/aws/cloudformation.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    InstanceType=c7a.2xlarge \
    Architecture=amd64 \
    VpcId=vpc-xxxxxxxx \
    SubnetId=subnet-xxxxxxxx \
    AllowedPostgresCidr=10.0.0.0/16 \
    DatabasePassword='YourStrongPasswordHere!'
```

**Included security defaults:** IMDSv2 required, encrypted gp3 EBS volumes, TLS (`hostssl`) + `scram-sha-256` enforced, no SSH port exposed (use AWS Systems Manager Session Manager), optional encrypted private S3 backup bucket.

---

## 3. Google Cloud 1-Click (Terraform / Cloud Shell)

[![Open in Cloud Shell](https://gstatic.com/cloudssh/images/open-btn.svg)](https://shell.cloud.google.com/cloudshell/editor?cloudshell_git_repo=https://github.com/justusepostgres/pg_lamina&cloudshell_working_dir=deploy/gcp)

```sh
cd deploy/gcp
terraform init
terraform apply \
  -var="project_id=my-gcp-project" \
  -var="allowed_postgres_cidr=203.0.113.10/32" \
  -var="db_password=YourStrongPasswordHere!"
```

---

## 4. Microsoft Azure 1-Click (Terraform / Cloud Shell)

```sh
cd deploy/azure
terraform init
terraform apply \
  -var="allowed_postgres_cidr=203.0.113.10/32" \
  -var="ssh_public_key=$(cat ~/.ssh/id_ed25519.pub)" \
  -var="db_password=YourStrongPasswordHere!"
```

---

## 5. Any Cloud Kubernetes — Unified CloudNativePG Helm Chart (EKS / GKE / AKS / OKE)

1. Install the CloudNativePG operator (one-time per cluster):
   ```sh
   helm repo add cnpg https://cloudnative-pg.github.io/charts
   helm upgrade --install cnpg cnpg/cloudnative-pg --namespace cnpg-system --create-namespace
   ```
2. Deploy a `pg_lamina` CloudNativePG cluster (use `instances=1` for Format v2 `0.4.x` workloads; multi-instance streaming replication applies only to standard PostgreSQL tables or legacy `0.3.x`):
   ```sh
   helm upgrade --install pg-lamina ./deploy/helm/pg-lamina \
     --namespace analytics --create-namespace \
     --set instances=1 \
     --set storage.size=200Gi \
     --set storage.storageClass=gp3
   ```

To enable automated S3, GCS, or Azure Blob WAL archiving + daily backups for standard PostgreSQL tables (or legacy `0.3.x` `lamina.segments`), set `backup.enabled=true` and `backup.destinationPath` in `values.yaml`.

> [!WARNING]
> **Format v2 (`0.4.x`) Backup & Replication Limitation:** Format v2 columnar part files under `$PGDATA/pg_lamina/` are written via POSIX file I/O and are **not WAL-logged**. WAL-based streaming replication, WAL/Barman PITR, and online physical backups during concurrent columnar writes do **not** replicate or recover `$PGDATA/pg_lamina/` part bytes (leaving `lamina.parts` referencing missing part files on replicas or restored instances). Supported backup for Format v2 (`0.4.x`) is an **offline/cold full `$PGDATA` snapshot** (including `$PGDATA/pg_lamina/`) taken with PostgreSQL shut down. See [Backup & replication](../README.md#backup--replication).

---

## 6. Developer PaaS (Railway, Render, Fly.io)

- **Render:** [![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/justusepostgres/pg_lamina) (uses `deploy/render/render.yaml` when linked as Blueprint).
- **Railway:** Create a new project from this GitHub repo pointing to `deploy/railway/railway.toml`, attach a volume at `/var/lib/postgresql/data`, and set `POSTGRES_PASSWORD` and `PGDATA=/var/lib/postgresql/data/pgdata`.
- **Fly.io:**
  ```sh
  fly launch --config deploy/fly/fly.toml --no-deploy
  fly secrets set POSTGRES_PASSWORD="$(openssl rand -base64 24)"
  fly volumes create pg_lamina_data --size 50 --region iad
  fly deploy --config deploy/fly/fly.toml
  ```

---

## Sizing & Tuning Notes

- **Memory balance:** `pg_lamina` reads columnar segments via `pread` and relies heavily on the OS page cache plus its native `rayon`/`mimalloc` execution pool. Keep PostgreSQL `shared_buffers` modest (~20% of RAM, capped at 16 GiB) so the OS page cache has plenty of room for hot granules.
- **CPU & SIMD:** `amd64` (AVX2/AVX-512 on AWS `c7a`/`c6a`, GCP `c3d`, Azure `D*as_v5`) and `arm64` (NEON on AWS Graviton `c8g`/`c7g`, Oracle Ampere) are both natively supported and published in GitHub Releases and GHCR.
- **TLS & Network:** All VM templates enforce `hostssl` with `scram-sha-256`. Always restrict `AllowedPostgresCidr` / `allowed_postgres_cidr` to your VPC, VPN, or static egress IP.
