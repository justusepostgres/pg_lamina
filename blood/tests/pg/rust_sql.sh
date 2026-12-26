#!/bin/bash
# the SQL tests of the Rust version that still apply, each in a new database: rust_sql.sh NAME
C=$(cd "$(dirname "$0")" && pwd)/cluster.sh; RUST_DIR=${RUST_DIR:-$(cd "$(dirname "$0")/../.." && pwd)/build/rust}
# Two checks expect `FROM t AS e(x)` to be refused, which works here (sql/column_aliases.sql): leave them out for blood.
script() {
  if [ "$1" = blood ]; then perl -0pe 's/    BEGIN\n[^\n]*AS e\(x\).*?\n    END;\n//gs' "$2"; else cat "$2"; fi
}
bad=0
for t in v04_native_integration heap_convert_reconcile auto_reconcile_bgworker upgrade_0_4_1 upgrade_0_3_1 topk-nan tuple-deform; do
  "$C" psql "$1" -q -d postgres -c "drop database if exists r with (force)" -c "create database r" > /dev/null 2>&1
  grep -qi "create extension" "$RUST_DIR/tests/$t.sql" || "$C" psql "$1" -q -d r -c "create extension pg_lamina"
  out=$(script "$1" "$RUST_DIR/tests/$t.sql" | "$C" psql "$1" -q -d r -v ON_ERROR_STOP=1 -v events_parquet="$RUST_DIR/tests/fixtures/events.parquet" 2>&1) \
    && echo "ok   $t" || { echo "FAIL $t"; echo "$out" | grep -A3 "ERROR\|FATAL" | head -${LINES_SHOWN:-6}; bad=1; }
done
exit $bad
