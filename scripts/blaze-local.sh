#!/usr/bin/env bash
# Isolated development builds; benchmark/release artifacts remain Cargo's.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
case "${BLAZE_VARIANT:-stable}" in
  stable) TOOL="$ROOT/.local/blaze-install"; MIRROR="$ROOT/.local/blaze-workspace"; export BLAZE_HOME="$ROOT/.local/blaze-state" ;;
  canary) TOOL="$ROOT/.local/blaze-canary"; MIRROR="$ROOT/.local/blaze-canary-workspace"; export BLAZE_HOME="$ROOT/.local/blaze-canary-state" ;;
  *) echo 'BLAZE_VARIANT must be stable or canary' >&2; exit 2 ;;
esac
export BLAZE_CACHE="$BLAZE_HOME/cache"
export BLAZE_MEMORY_MAX=6G BLAZE_OWN_BASE_MEMORY=3G BLAZE_SPARE=0
export PATH="$TOOL/bin:$PATH"
mkdir -p "$MIRROR" "$BLAZE_HOME"
chmod 700 "$BLAZE_HOME"
if [[ "$(uname -s)" == Darwin ]]; then
  taskpolicy -B -p "$$"
  export PGRX_PG_CONFIG_PATH=${PGRX_PG_CONFIG_PATH:-/opt/homebrew/opt/postgresql@17/bin/pg_config}
  export LIBCLANG_PATH=${LIBCLANG_PATH:-/Library/Developer/CommandLineTools/usr/lib}
fi
case "${1:-build}" in
  build|check|test)
    for directory in src sql vendor .cargo tests; do
      mkdir -p "$MIRROR/$directory"
      rsync -a --delete "$ROOT/$directory/" "$MIRROR/$directory/"
    done
    rsync -a "$ROOT/Cargo.toml" "$ROOT/Cargo.lock" "$ROOT/pg_analytics.control" "$MIRROR/"
    ;;
esac
cd "$MIRROR"
if [[ $# -eq 0 ]]; then set -- build --lib --locked -j2; fi
exec blaze "$@"
