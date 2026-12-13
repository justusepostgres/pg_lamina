#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_MAJOR=${PG_MAJOR:-17}
if [[ -z "${PG_BIN:-}" ]]; then
  if [[ -x "/usr/lib/postgresql/${PG_MAJOR}/bin/psql" ]]; then
    PG_BIN="/usr/lib/postgresql/${PG_MAJOR}/bin"
  elif [[ -x "/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin/psql" ]]; then
    PG_BIN="/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin"
  else
    PG_BIN=$(dirname "$(command -v psql)")
  fi
fi
export PG_BIN
export PGHOST="$ROOT/.local/socket" PGPORT=55437 PGUSER=postgres

# Pure-native v0.4 unit tests + SQL integration tests
cargo test --lib --locked --no-default-features --features "pg${PG_MAJOR}"

"$PG_BIN/dropdb" --if-exists pg_lamina_test
"$PG_BIN/createdb" pg_lamina_test
"$PG_BIN/psql" -X -d pg_lamina_test \
  -v events_parquet="$ROOT/tests/fixtures/events.parquet" \
  -f "$ROOT/tests/v04_native_integration.sql"
echo "v0.4 native integration tests passed"
