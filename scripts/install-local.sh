#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_MAJOR=${PG_MAJOR:-17}
if [[ -n "${PGRX_PG_CONFIG_PATH:-}" ]]; then
  PG_CONFIG="$PGRX_PG_CONFIG_PATH"
elif [[ -x "/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config" ]]; then
  PG_CONFIG="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"
elif [[ -x "/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin/pg_config" ]]; then
  PG_CONFIG="/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin/pg_config"
else
  PG_CONFIG=$(command -v pg_config)
fi
# Resolve both destinations before copying anything: a failed command substitution
# inside an install argument otherwise leaves a path rooted at /.
PKGLIBDIR=$("$PG_CONFIG" --pkglibdir)
SHAREDIR=$("$PG_CONFIG" --sharedir)
[[ "$PKGLIBDIR" == /* && "$PKGLIBDIR" != / && "$SHAREDIR" == /* && "$SHAREDIR" != / ]]
BUILD_TARGET=${CARGO_TARGET_DIR:-$ROOT/target}
LIB="$BUILD_TARGET/release/libpg_lamina.so"
SUFFIX=so
if [[ "$(uname -s)" == Darwin ]]; then LIB="$BUILD_TARGET/release/libpg_lamina.dylib"; SUFFIX=dylib; fi
install -m 755 "$LIB" "$PKGLIBDIR/pg_lamina.$SUFFIX"
install -m 644 "$ROOT/pg_lamina.control" "$SHAREDIR/extension/pg_lamina.control"
for sql in "$ROOT"/sql/pg_lamina--*.sql; do
  install -m 644 "$sql" "$SHAREDIR/extension/$(basename "$sql")"
done
