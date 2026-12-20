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
SOCKET="${PG_LAMINA_SOCKET_DIR:-$ROOT/.local/socket}"
if [[ -z "${PG_LAMINA_SOCKET_DIR:-}" && ${#SOCKET} -ge 85 ]]; then
  SOCKET="/tmp/pgl_dev_$(printf '%s' "$ROOT" | cksum | cut -d' ' -f1)"
fi
export PGHOST="${PGHOST:-$SOCKET}" PGPORT=55437 PGUSER=postgres
PSQL=("$PG_BIN/psql" -XAtq -v ON_ERROR_STOP=1 -d pg_lamina_test)

expect_four() {
  local result
  result=$("${PSQL[@]}" -c "SELECT q->>'n' FROM lamina.query('SELECT count(*) AS n FROM events') q")
  [[ "$result" == 4 ]] || { echo "Unexpected recovered count: $result" >&2; exit 1; }
}

expect_four

# Hold a completed ingest uncommitted, then crash. Recovery must retain the
# original heap and discard its uncommitted analytical representation.
"${PSQL[@]}" -c "CREATE TABLE crash_source(id bigint); INSERT INTO crash_source VALUES(42);"
CRASH_PARQUET="$ROOT/tests/fixtures/crash_source.parquet"
PGAPPNAME=pg_lamina_recovery_writer "${PSQL[@]}" -c "BEGIN; SELECT lamina.ingest_parquet('$CRASH_PARQUET','crash_uncommitted',NULL,'crash_source'::regclass); SELECT pg_sleep(60); COMMIT;" > "$ROOT/.local/crash-writer.log" 2>&1 &
WRITER_PID=$!
for attempt in $(seq 1 100); do
  ready=$("${PSQL[@]}" -c "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='pg_lamina_recovery_writer' AND wait_event='PgSleep')")
  [[ "$ready" == t ]] && break
  sleep 0.1
done
if [[ "$ready" != t ]]; then
  kill "$WRITER_PID" 2>/dev/null || true
  echo 'Uncommitted conversion did not reach crash checkpoint' >&2
  exit 1
fi
"$PG_BIN/pg_ctl" -D "$ROOT/.local/pgdata" -m immediate -w stop
wait "$WRITER_PID" || true
bash "$ROOT/scripts/dev-cluster.sh" start
expect_four
result=$("${PSQL[@]}" -c "SELECT (SELECT count(*) FROM crash_source)=1 AND NOT EXISTS(SELECT FROM lamina.tables WHERE name='crash_uncommitted')")
[[ "$result" == t ]]
echo 'Crash recovery passed'
