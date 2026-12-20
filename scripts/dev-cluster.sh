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
DATA="$ROOT/.local/pgdata"
SOCKET="${PG_LAMINA_SOCKET_DIR:-$ROOT/.local/socket}"
if [[ -z "${PG_LAMINA_SOCKET_DIR:-}" && ${#SOCKET} -ge 85 ]]; then
  SOCKET="/tmp/pgl_dev_$(printf '%s' "$ROOT" | cksum | cut -d' ' -f1)"
fi
mkdir -p "$SOCKET"
chmod 700 "$SOCKET"
case "${1:-start}" in
  start)
    # Tool-launched macOS processes can inherit background scheduling.
    if [[ "$(uname -s)" == Darwin ]]; then taskpolicy -B -p "$$"; fi
    if [[ ! -f "$DATA/PG_VERSION" ]]; then
      "$PG_BIN/initdb" -D "$DATA" -U postgres --auth-local=trust --auth-host=reject --encoding=UTF8 --locale=C --data-checksums
      cat >> "$DATA/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$SOCKET'
port = 55437
shared_buffers = '128MB'
max_parallel_workers_per_gather = 4
wal_level = replica
EOF
    fi
    if ! "$PG_BIN/pg_ctl" -D "$DATA" status >/dev/null 2>&1; then
      "$PG_BIN/pg_ctl" -D "$DATA" -l "$ROOT/.local/postgres.log" -w start
    fi
    if [[ "$(uname -s)" == Darwin ]]; then
      read -r local_postmaster_pid < "$DATA/postmaster.pid"
      taskpolicy -B -p "$local_postmaster_pid"
    fi
    ;;
  stop)
    "$PG_BIN/pg_ctl" -D "$DATA" -m fast -w stop
    if [[ "$SOCKET" == /tmp/pgl_dev_* ]]; then rmdir "$SOCKET" 2>/dev/null || true; fi
    ;;
  *) echo 'usage: dev-cluster.sh start|stop' >&2; exit 2 ;;
esac
