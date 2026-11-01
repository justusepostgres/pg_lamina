#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_CONFIG=${PGRX_PG_CONFIG_PATH:-/opt/homebrew/opt/postgresql@17/bin/pg_config}
LIB="$ROOT/target/release/libpg_analytics.so"
SUFFIX=so
if [[ "$(uname -s)" == Darwin ]]; then LIB="$ROOT/target/release/libpg_analytics.dylib"; SUFFIX=dylib; fi
install -m 755 "$LIB" "$("$PG_CONFIG" --pkglibdir)/pg_analytics.$SUFFIX"
install -m 644 "$ROOT/pg_analytics.control" "$("$PG_CONFIG" --sharedir)/extension/pg_analytics.control"
for sql in "$ROOT"/sql/pg_analytics--*.sql; do
  install -m 644 "$sql" "$("$PG_CONFIG" --sharedir)/extension/$(basename "$sql")"
done
