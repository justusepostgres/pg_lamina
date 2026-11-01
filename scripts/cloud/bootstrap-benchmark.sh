#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
export PATH="/usr/lib/postgresql/17/bin:$PATH"
mkdir -p /work/logs /work/pg-analytics/.local/bin /work/pg-analytics/.local/clickbench
apt-get update
apt-get install -y --no-install-recommends build-essential cmake pkg-config libssl-dev \
  postgresql-server-dev-17 python3 curl ca-certificates procps
printf '%s  %s\n' '7a0135283240abb64c87713e3280d70461954028d6426374b7e4e59f7dca6a56' /work/timescaledb-2.31.0.tar.gz | sha256sum -c -
tar -xzf /work/timescaledb-2.31.0.tar.gz -C /work
cmake -S /work/timescaledb-2.31.0 -B /work/timescaledb-build \
  -DCMAKE_BUILD_TYPE=Release -DPG_CONFIG=/usr/lib/postgresql/17/bin/pg_config \
  -DREGRESS_CHECKS=OFF -DTAP_CHECKS=OFF -DUSE_TELEMETRY=OFF -DWARNINGS_AS_ERRORS=OFF \
  > /work/logs/timescaledb-configure.log 2>&1
cmake --build /work/timescaledb-build -j2 > /work/logs/timescaledb-build.log 2>&1
cmake --install /work/timescaledb-build > /work/logs/timescaledb-install.log 2>&1
curl --fail --location --retry 3 \
  https://github.com/ClickHouse/ClickHouse/releases/download/v26.10.2.103-stable/clickhouse-common-static-26.10.2.103-arm64.tgz \
  -o /work/clickhouse-arm64.tgz
printf '%s  %s\n' 'bd59e072630c8884037575c59dad664330fd69c4247da334c9cf1b3f79a1a4c4' /work/clickhouse-arm64.tgz | sha256sum -c -
mkdir -p /work/clickhouse-package
tar -xzf /work/clickhouse-arm64.tgz -C /work/clickhouse-package
install -m755 /work/clickhouse-package/clickhouse-common-static-26.10.2.103/usr/bin/clickhouse /work/pg-analytics/.local/bin/clickhouse
curl --fail --location --retry 3 \
  https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet \
  -o /work/pg-analytics/.local/clickbench/hits_0.parquet
printf '%s  %s\n' 'fa134fe101e68324e0de851146fda69624f5cbb707d387141d1c2a88a219a16d' /work/pg-analytics/.local/clickbench/hits_0.parquet | sha256sum -c -
{
  uname -a
  postgres --version
  pg_config --version
  /work/pg-analytics/.local/bin/clickhouse --version
  df -h /work
  cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max
} > /work/logs/environment.txt
printf '%s\n' 'Benchmark dependencies and partition zero ready' > /work/logs/setup-status.txt
