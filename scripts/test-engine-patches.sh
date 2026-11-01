#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
for filter in 'topk::tests' 'repartition::tests' 'bytes_view::tests'; do
  cargo test --manifest-path "$ROOT/vendor/datafusion-physical-plan/Cargo.toml" \
    --release --locked -j 4 --target-dir "$ROOT/target/vendor-tests" --lib "$filter"
done
