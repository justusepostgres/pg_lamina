#!/bin/bash
# A private PostgreSQL cluster for one version of the extension.
#   cluster.sh install|start|stop|data|socket NAME, cluster.sh psql NAME [PSQL OPTIONS]
# NAME is `blood` for this repository or `rust` for the reference, which tests/rust/setup.sh builds
# (RUST_DIR names another build). PG_CONFIG picks the PostgreSQL version. The clusters live in build/pg.
set -e
R=$(cd "$(dirname "$0")/../.." && pwd)
PGC=${PG_CONFIG:-pg_config}; B=$("$PGC" --bindir); V=$("$PGC" --version | sed 's/[^0-9]*\([0-9]*\).*/\1/')
RUST_DIR=${RUST_DIR:-$R/build/rust}
CMD=$1; NAME=$2; shift 2
D=$R/build/pg/$NAME
PORT=$([ "$NAME" = rust ] && echo 55451 || echo 55450)
# A path to a socket has at most 107 bytes. Below a long directory the sockets are in /tmp.
S=$D/sock; [ ${#S} -le 88 ] || S=/tmp/pg_lamina_tests_$(id -u)/$(cksum <<< "$D" | cut -d' ' -f1)
case $CMD in
install)
  # PostgreSQL 17 only looks in its own directories.
  [ "$V" -ge 18 ] || { cp "$R/build/pg_lamina.so" "$("$PGC" --pkglibdir)/"; cp "$R"/ext/pg_lamina.control "$R"/ext/sql/*.sql "$("$PGC" --sharedir)/extension/"; exit; }
  mkdir -p "$D/lib" "$D/share/extension"
  if [ "$NAME" = blood ]; then
    so=$R/build/pg_lamina.so; from=$R/ext
  else
    so=$RUST_DIR/target/release/libpg_lamina.so; from=$RUST_DIR
  fi
  # A new file, so that servers which have the old one open keep it.
  cp "$so" "$D/lib/pg_lamina.so.new"; mv "$D/lib/pg_lamina.so.new" "$D/lib/pg_lamina.so"
  cp "$from"/pg_lamina.control "$from"/sql/*.sql "$D/share/extension/"
  sed -i 's|\$libdir/||' "$D/share/extension/pg_lamina.control";;
start)
  [ -d "$D/data" ] || "$B/initdb" -D "$D/data" -A trust -U postgres --no-sync -E UTF8 --locale=C.UTF-8 > /dev/null
  [ "$S" = "$D/sock" ] || mkdir -p -m 700 "${S%/*}"; mkdir -p "$S"
  PATHS=; [ "$V" -lt 18 ] || PATHS="-c extension_control_path=$D/share:\\\$system -c dynamic_library_path=$D/lib:\\\$libdir"
  set -o pipefail
  "$B/pg_ctl" -D "$D/data" -l "$D/log" -w start -o "-c listen_addresses= -k $S -p $PORT -c fsync=off -c max_wal_size=8GB \
    -c shared_buffers=512MB $PATHS $*" | tail -1;;
stop) "$B/pg_ctl" -D "$D/data" -m "${1:-fast}" -w stop | tail -1;;
psql) exec "$B/psql" -X -h "$S" -p "$PORT" -U postgres "$@";;
data) echo "$D/data";;
socket) echo "$S";;
esac
