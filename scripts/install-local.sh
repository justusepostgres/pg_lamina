#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_CONFIG=${PGRX_PG_CONFIG_PATH:-/opt/homebrew/opt/postgresql@17/bin/pg_config}
# Resolve both destinations before copying anything: a failed command substitution
# inside an install argument otherwise leaves a path rooted at /.
PKGLIBDIR=$("$PG_CONFIG" --pkglibdir)
SHAREDIR=$("$PG_CONFIG" --sharedir)
[[ "$PKGLIBDIR" == /* && "$PKGLIBDIR" != / && "$SHAREDIR" == /* && "$SHAREDIR" != / ]]
BUILD_TARGET=${CARGO_TARGET_DIR:-$ROOT/target}
LIB="$BUILD_TARGET/release/libpg_analytics.so"
SUFFIX=so
if [[ "$(uname -s)" == Darwin ]]; then LIB="$BUILD_TARGET/release/libpg_analytics.dylib"; SUFFIX=dylib; fi
install -m 755 "$LIB" "$PKGLIBDIR/pg_analytics.$SUFFIX"
install -m 644 "$ROOT/pg_analytics.control" "$SHAREDIR/extension/pg_analytics.control"
for sql in "$ROOT"/sql/pg_analytics--*.sql; do
  install -m 644 "$sql" "$SHAREDIR/extension/$(basename "$sql")"
done
