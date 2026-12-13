#!/usr/bin/env bash
set -Eeuo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
image=${1:?usage: smoke-image.sh IMAGE [PG_MAJOR]}
pg_major=${2:-${PG_MAJOR:-17}}
if [[ ! "$pg_major" =~ ^[0-9]+$ ]]; then
  echo "ERROR: Invalid PG_MAJOR: $pg_major" >&2
  exit 1
fi
docker run --rm --entrypoint /bin/bash \
  -v "$ROOT/tests/fixtures/events.parquet:/tmp/events.parquet:ro" \
  -e "PG_MAJOR=${pg_major}" "$image" -Eeuo pipefail -c '
export PATH=/usr/lib/postgresql/${PG_MAJOR}/bin:$PATH
export PGDATA=/tmp/lamina-smoke PGHOST=/tmp PGUSER=postgres
initdb -D "$PGDATA" -U postgres --auth-local=trust --auth-host=reject
trap '\''pg_ctl -D "$PGDATA" -m immediate -w stop'\'' EXIT
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=" -w start
psql -X -v ON_ERROR_STOP=1 -d postgres <<SQL
CREATE EXTENSION pg_lamina;
SELECT lamina.ingest_parquet('\''/tmp/events.parquet'\'', '\''smoke'\'', NULL, NULL);
DO \$\$ BEGIN
  ASSERT (SELECT q->>'\''n'\'' FROM lamina.query('\''SELECT count(*) AS n FROM smoke'\'') q) = '\''4'\'';
END \$\$;
SQL
'
