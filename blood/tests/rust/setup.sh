#!/bin/bash
# Clones the reference version into build/rust with the harnesses in this directory, and builds its test binary and its .so.
# setup.sh [REPOSITORY]; PG_CONFIG picks the PostgreSQL version.
set -e
R=$(cd "$(dirname "$0")/../.." && pwd)
FROM=${1:-https://github.com/justusepostgres/pg_lamina}
D=$R/build/rust
export PGRX_PG_CONFIG_PATH=$(command -v "${PG_CONFIG:-pg_config}")
PG=pg$("${PG_CONFIG:-pg_config}" --version | sed 's/[^0-9]*\([0-9]*\).*/\1/')
[ -d "$D" ] || git clone -q "$FROM" "$D"
cd "$D"
git checkout -q 85327d9
cp "$R/tests/rust/parity_harness.rs" src/exec_v2/
cp "$R/tests/rust/parity_ingest.rs" src/
grep -q parity_harness src/exec_v2/mod.rs || printf '\n#[cfg(test)]\nmod parity_harness;\n' >> src/exec_v2/mod.rs
grep -q parity_ingest src/ingest_v2.rs || printf '\n#[cfg(test)]\n#[path = "parity_ingest.rs"]\nmod parity_ingest;\n' >> src/ingest_v2.rs
cargo build --release --no-default-features --features "$PG"
cargo test --release --no-default-features --features "$PG" --lib --no-run
