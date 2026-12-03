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
rustc --edition 2021 --test "$ROOT/tests/condition-cache-state.rs" -o "$ROOT/.local/condition-cache-state-tests"
"$ROOT/.local/condition-cache-state-tests"
# Only this dedicated test database is recreated.
"$PG_BIN/dropdb" --if-exists pg_lamina_test
"$PG_BIN/createdb" pg_lamina_test
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integration.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/sorted-conversion.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/metadata-upgrade.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/append.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/compact.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/hybrid-ingestion.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/cold-metadata.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/byte-lengths.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/grouped-byte-lengths.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/frequent-text-lengths.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/column-compression.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/column-dictionary-limit.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/parent-bucket-topk.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integer-encodings.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/bloom-columns.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/file-ordering.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/frequency-distinct-sets.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/sorted-integer-distinct.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/regexp-replace-columns.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integer-conversion-totals.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/conversion-memory.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/prepared-reads.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/schema-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/catalog-cache-scale.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/condition-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/limited-condition-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/row-group-scan.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/plan-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/physical-plan-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/partial-aggregation.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/exact-top-count.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/encoded-counts.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/sealed-distinct.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/distinct-run-filter.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/ordered-prefix.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/frequency-summary.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/text-subgroup-counts.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/grouped-distinct.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/grouped-distinct-pairs.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integer-frequency.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/tuple-deform.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/encoded-sums.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/encoded-multi.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/direct-statistics.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/footer-extrema.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/row-selection-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/selection-count-routing.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/selection-scan-metrics.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/decoded-selection-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/conjunct-selection.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/selection-topk-policy.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integer-prepass.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/integer-prepass-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/group-key-minima.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/subgroup-frequency.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/text-frequency-distinct.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/dictionary-filter.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/dictionary-mixed.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/dictionary-fallback-cache.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/packed-spill-sort.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/execution-profile.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/topk-nan.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/late-materialization.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/timestamp-window.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/memory-budget.sql"
"$PG_BIN/psql" -X -d pg_lamina_test -f "$ROOT/tests/query-workers.sql"
python3 "$ROOT/scripts/cache-snapshot-test.py"
python3 "$ROOT/scripts/test-condition-snapshot.py"
python3 "$ROOT/scripts/test-condition-count-snapshot.py"
python3 "$ROOT/scripts/test-late-snapshot.py"

python3 "$ROOT/scripts/test-exact-top-count-snapshot.py"

python3 "$ROOT/scripts/test-physical-plan-cache-snapshot.py"

python3 "$ROOT/scripts/test-encoded-count-snapshot.py"
python3 "$ROOT/scripts/test-encoded-count-snapshot.py" --aggregate scalar

python3 "$ROOT/scripts/test-dictionary-snapshot.py"
python3 "$ROOT/scripts/test-integer-prepass-snapshot.py"
python3 "$ROOT/scripts/test-integer-prepass-snapshot.py" --cache
python3 "$ROOT/scripts/test-decoded-selection-snapshot.py"
python3 "$ROOT/scripts/test-append-concurrency.py"
python3 "$ROOT/scripts/test-compact-concurrency.py"
python3 "$ROOT/scripts/test-hybrid-concurrency.py"
python3 "$ROOT/scripts/test-direct-ingest.py"
