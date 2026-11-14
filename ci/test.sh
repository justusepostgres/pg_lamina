#!/usr/bin/env bash
set -Eeuo pipefail
cleanup() { bash scripts/dev-cluster.sh stop || true; }
trap cleanup EXIT
bash scripts/dev-cluster.sh start
bash scripts/test.sh
bash scripts/recovery-test.sh
