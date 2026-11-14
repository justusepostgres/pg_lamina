#!/usr/bin/env bash
set -Eeuo pipefail
image=${1:?usage: smoke-image.sh IMAGE}
docker run --rm --entrypoint /bin/bash "$image" -Eeuo pipefail -c '
export PATH=/usr/lib/postgresql/17/bin:$PATH
export PGDATA=/tmp/lamina-smoke PGHOST=/tmp PGUSER=postgres
initdb -D "$PGDATA" -U postgres --auth-local=trust --auth-host=reject
trap '\''pg_ctl -D "$PGDATA" -m immediate -w stop'\'' EXIT
pg_ctl -D "$PGDATA" -o "-k /tmp -c listen_addresses=" -w start
psql -X -v ON_ERROR_STOP=1 -d postgres <<SQL
CREATE EXTENSION pg_lamina;
CREATE TABLE smoke_source(id bigint, category text);
INSERT INTO smoke_source VALUES (1, '\''a'\''), (2, '\''a'\''), (3, NULL);
SELECT analytics.convert_table('\''smoke_source'\'', '\''smoke'\'');
DO \$\$ BEGIN
  ASSERT to_regclass('\''smoke_source'\'') IS NULL;
  ASSERT (SELECT q->>'\''n'\'' FROM analytics.query('\''SELECT count(*) AS n FROM smoke'\'') q) = '\''3'\'';
END \$\$;
SQL
'
