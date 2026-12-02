#!/usr/bin/env bash
set -Eeuo pipefail
image=${1:?usage: smoke-image.sh IMAGE [PG_MAJOR]}
pg_major=${2:-${PG_MAJOR:-17}}
if [[ ! "$pg_major" =~ ^[0-9]+$ ]]; then
  echo "ERROR: Invalid PG_MAJOR: $pg_major" >&2
  exit 1
fi
docker run --rm --entrypoint /bin/bash -e "PG_MAJOR=${pg_major}" "$image" -Eeuo pipefail -c '
export PATH=/usr/lib/postgresql/${PG_MAJOR}/bin:$PATH
export PGDATA=/tmp/lamina-smoke PGHOST=/tmp PGUSER=postgres
initdb -D "$PGDATA" -U postgres --auth-local=trust --auth-host=reject
trap '\''pg_ctl -D "$PGDATA" -m immediate -w stop'\'' EXIT
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=" -w start
psql -X -v ON_ERROR_STOP=1 -d postgres <<SQL
CREATE EXTENSION pg_lamina;
CREATE TABLE smoke_source(id bigint, category text);
INSERT INTO smoke_source VALUES (1, '\''a'\''), (2, '\''a'\''), (3, NULL);
SELECT lamina.convert_table('\''smoke_source'\'', '\''smoke'\'');
DO \$\$ BEGIN
  ASSERT to_regclass('\''smoke_source'\'') IS NOT NULL;
  ASSERT (SELECT q->>'\''n'\'' FROM lamina.query('\''SELECT count(*) AS n FROM smoke'\'') q) = '\''3'\'';
END \$\$;
SQL
'
