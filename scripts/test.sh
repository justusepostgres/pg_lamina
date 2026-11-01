#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PG_BIN=${PG_BIN:-/opt/homebrew/opt/postgresql@17/bin}
export PGHOST="$ROOT/.local/socket" PGPORT=55437 PGUSER=postgres
# Only this dedicated test database is recreated.
"$PG_BIN/dropdb" --if-exists pg_analytics_test
"$PG_BIN/createdb" pg_analytics_test
"$PG_BIN/psql" -X -d pg_analytics_test -f "$ROOT/tests/integration.sql"
"$PG_BIN/psql" -X -d pg_analytics_test -f "$ROOT/tests/sorted-conversion.sql"
"$PG_BIN/psql" -X -d pg_analytics_test -f "$ROOT/tests/prepared-reads.sql"
python3 "$ROOT/scripts/cache-snapshot-test.py"
