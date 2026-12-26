#!/bin/bash
# Build and test the extension for PostgreSQL 17 and 19 in a container, after `make` on the host: run.sh [VERSION...]
# Prints where the output of tests/pg/sql differs from that of the host's PostgreSQL, and the results of the Rust version's tests.
set -e
H=$(cd "$(dirname "$0")" && pwd); R=$(cd "$H/../../.." && pwd); RUST_DIR=${RUST_DIR:-$R/build/rust}
if [ "$1" != inside ]; then
  podman build -q -t lamina-versions "$H" > /dev/null
  "$H/../cluster.sh" start blood > /dev/null 2>&1 || true
  mkdir -p "$R/build/versions"; O=$R/build/versions
  "$H/../outputs.sh" blood "$O/18"
  for v in "${@:-17 19}"; do for n in $v; do
    podman run --rm --userns=keep-id --shm-size=1g -v "$R:/repo:ro" -v "$RUST_DIR:/rust:ro" -v "$O:/out" lamina-versions bash /repo/tests/pg/versions/run.sh inside "$n"
    echo "== PostgreSQL $n against 18"; diff -r "$O/18" "$O/$n" && echo same
  done; done
  exit
fi
v=$2; W=/tmp/w; mkdir -p $W/build; cd $W
cp -r /repo/ext /repo/tests /repo/Makefile /repo/src /repo/package.blood .
cp /repo/build/lamina.h /repo/build/liblamina.a build/; touch build/*
export PG_CONFIG=/usr/lib/postgresql/$v/bin/pg_config RUST_DIR=/rust PYTHONDONTWRITEBYTECODE=1
make PG_CONFIG=$PG_CONFIG 2>&1 | grep -E "error|warning" || true
tests/pg/cluster.sh install blood; tests/pg/cluster.sh start blood -c shared_preload_libraries=pg_lamina
echo "== Rust's SQL tests on PostgreSQL $v"; tests/pg/rust_sql.sh blood || true
echo "== Rust's end-to-end tests on PostgreSQL $v"; python3 tests/pg/rust_e2e.py blood e2e_milestones --pg-major "$v" 2>&1 | grep "FAIL\|Summary" | cut -c1-200 || true
tests/pg/cluster.sh stop blood > /dev/null; tests/pg/cluster.sh start blood > /dev/null
tests/pg/outputs.sh blood "/out/$v"
