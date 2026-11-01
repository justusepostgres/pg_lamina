#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
export CARGO_HOME=/work/cargo RUSTUP_HOME=/work/rustup
export PATH="$CARGO_HOME/bin:/usr/lib/postgresql/17/bin:$PATH"
export PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/17/bin/pg_config
mkdir -p /work/logs
apt-get update
apt-get install -y --no-install-recommends build-essential clang llvm-dev pkg-config \
  libssl-dev libreadline-dev zlib1g-dev postgresql-server-dev-17 python3 cmake git curl ca-certificates
if [[ ! -x "$CARGO_HOME/bin/rustup" ]]; then
  curl --fail --location --retry 3 --proto '=https' --tlsv1.2 https://sh.rustup.rs -o /work/rustup-init.sh
  sha256sum /work/rustup-init.sh
  bash /work/rustup-init.sh -y --profile minimal --default-toolchain 1.92.0
fi
rustup default 1.92.0
{
  uname -a
  postgres --version
  pg_config --version
  rustc --version
  cargo --version
  df -h /work
  cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max
} > /work/logs/environment.txt
cd /work/pg-analytics
cargo build --release --locked -j2 > /work/logs/cargo-build.log 2>&1
printf '%s\n' 'Rust extension build complete' > /work/logs/build-status.txt
