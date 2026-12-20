#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
if [[ "$(uname -s)" == Darwin ]]; then
  taskpolicy -B -p "$$" >/dev/null 2>&1 || true
  export LIBCLANG_PATH="${LIBCLANG_PATH:-/Library/Developer/CommandLineTools/usr/lib}"
fi

PG_MAJOR=${PG_MAJOR:-17}
if [[ -z "${PG_BIN:-}" ]]; then
  if [[ -x "/usr/lib/postgresql/${PG_MAJOR}/bin/psql" ]]; then
    PG_BIN="/usr/lib/postgresql/${PG_MAJOR}/bin"
  elif [[ -x "/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin/psql" ]]; then
    PG_BIN="/opt/homebrew/opt/postgresql@${PG_MAJOR}/bin"
  elif command -v psql >/dev/null 2>&1; then
    PG_BIN=$(dirname "$(command -v psql)")
  else
    PG_BIN=""
  fi
fi
export PG_BIN
if [[ -n "$PG_BIN" && -z "${PGRX_PG_CONFIG_PATH:-}" ]]; then
  export PGRX_PG_CONFIG_PATH="$PG_BIN/pg_config"
fi

DEFAULT_SOCKET="$ROOT/.local/socket"
DEFAULT_PORT="55437"
export PGHOST="${PGHOST:-$DEFAULT_SOCKET}"
export PGPORT="${PGPORT:-$DEFAULT_PORT}"
export PGUSER="${PGUSER:-postgres}"
export PGDATABASE="${PGDATABASE:-pg_lamina_e2e_verus}"

NEEDS_PG=1
EFF_PG_BIN="$PG_BIN"
EFF_HOST="$PGHOST"
EFF_PORT="$PGPORT"

args=("$@")
i=0
while [[ $i -lt ${#args[@]} ]]; do
  arg="${args[$i]}"
  case "$arg" in
    --list|--self-test|--help|-h)
      NEEDS_PG=0
      ;;
    --pg-bin=*)
      EFF_PG_BIN="${arg#--pg-bin=}"
      ;;
    --pg-bin)
      if [[ $((i + 1)) -lt ${#args[@]} ]]; then
        i=$((i + 1))
        EFF_PG_BIN="${args[$i]}"
      fi
      ;;
    --host=*)
      EFF_HOST="${arg#--host=}"
      ;;
    --host)
      if [[ $((i + 1)) -lt ${#args[@]} ]]; then
        i=$((i + 1))
        EFF_HOST="${args[$i]}"
      fi
      ;;
    --port=*)
      EFF_PORT="${arg#--port=}"
      ;;
    --port)
      if [[ $((i + 1)) -lt ${#args[@]} ]]; then
        i=$((i + 1))
        EFF_PORT="${args[$i]}"
      fi
      ;;
  esac
  i=$((i + 1))
done

STARTED_DEV_CLUSTER=0
cleanup() {
  if [[ "$STARTED_DEV_CLUSTER" == "1" ]]; then
    PG_BIN="${EFF_PG_BIN:-$PG_BIN}" bash "$ROOT/scripts/dev-cluster.sh" stop >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ "$NEEDS_PG" == "1" ]]; then
  if [[ -z "$EFF_PG_BIN" || ! -x "$EFF_PG_BIN/pg_isready" ]]; then
    echo "Error: PostgreSQL binaries not found (PG_BIN=${EFF_PG_BIN:-<unset>}). Set PG_BIN or pass --pg-bin." >&2
    exit 1
  fi
  if ! "$EFF_PG_BIN/pg_isready" -h "$EFF_HOST" -p "$EFF_PORT" -q >/dev/null 2>&1; then
    if [[ "$EFF_HOST" == "$DEFAULT_SOCKET" && "$EFF_PORT" == "$DEFAULT_PORT" ]]; then
      PG_BIN="$EFF_PG_BIN" bash "$ROOT/scripts/dev-cluster.sh" start
      STARTED_DEV_CLUSTER=1
      if ! "$EFF_PG_BIN/pg_isready" -h "$EFF_HOST" -p "$EFF_PORT" -q >/dev/null 2>&1; then
        echo "Error: dev-cluster started but pg_isready still failing at $EFF_HOST:$EFF_PORT" >&2
        exit 1
      fi
    else
      echo "Error: PostgreSQL is not reachable at $EFF_HOST:$EFF_PORT" >&2
      exit 1
    fi
  fi
fi

set +e
python3 "$ROOT/tests/e2e_verus/run_e2e_verus.py" "$@"
rc=$?
set -e
exit "$rc"
