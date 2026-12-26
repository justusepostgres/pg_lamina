#!/bin/bash
# Compares this engine with the reference on the same data, outside PostgreSQL. Run tests/rust/setup.sh first.
#   engine.sh data                 write the test tables and files (done once by the others)
#   engine.sh queries              tests/parity/pg.sql and ch.sql
#   engine.sh prune                random filters over sorted tables
#   engine.sh mixed SEED COUNT     random aggregates over all tables
#   engine.sh types SEED COUNT     random expressions of every type through subqueries, groups, joins and windows
#   engine.sh ingest               Parquet files of every type, encoding and codec, part by part
#   engine.sh merge                merged parts against parts written at once
#   engine.sh server               the socket server against the command line
#   engine.sh casts SEED N   single values between text and numbers
#   engine.sh clickbench PART [TRIES]   time ClickBench over a part directory of its table `hits`, best of 3 or TRIES
#   engine.sh all
cd "$(dirname "$0")/.." || exit 1
RUST_DIR=${RUST_DIR:-$PWD/build/rust}
O=build/engine; F=$O/tables; P=$O/parquet; T=$O/texts; S=$O/sorted
EVENTS="events=$F/events/0,$F/events/1,$F/events/2"
SORTED="s1=$S/1/0;s2=$S/2/0;s3=$S/3/0;s4=$S/4/0"
bad=0

tool() { blood build "lamina.tools.$1.main" --release -o "build/$1" > "$O/build.txt" 2>&1 || { cat "$O/build.txt"; exit 1; }; }

# The reference's test binary; its harnesses take their input from the environment.
harness() {
  local t; t=$(ls -t "$RUST_DIR"/target/release/deps/pg_lamina-* 2>/dev/null | grep -v '\.d$' | head -1)
  [ -n "$t" ] || { echo "no reference in $RUST_DIR: run tests/rust/setup.sh"; exit 1; }
  "$t" --ignored "$1" > "$O/harness.txt" 2>&1 || { tail -20 "$O/harness.txt"; bad=1; }
}

data() {
  mkdir -p "$O"
  [ -d "$F" ] || { mkdir -p "$F"; LAMINA_FIXTURES=$PWD/$F harness write_parity_fixtures; }
  [ -d "$P" ] || { mkdir -p "$P"; LAMINA_OUT=$PWD/$P harness write_parity_parquet; }
  [ -d "$T" ] || { mkdir -p "$T"; LAMINA_OUT=$PWD/$T harness write_parity_texts; }
  [ -d "$S" ] && return
  tool ingest
  local i=1 k
  for k in small,t path,f64 "" d,small; do
    mkdir -p "$S/$i"; build/ingest "$PWD/$P" "$S/$i" ${k:+sort=$k} > "$O/ingest.txt" 2>&1 || { tail -3 "$O/ingest.txt"; exit 1; }
    i=$((i + 1))
  done
}

# compare TABLES QUERIES DIALECT...
compare() {
  local tables=$1 queries=$2 d; shift 2
  for d in "$@"; do
    LAMINA_TABLES=$tables LAMINA_QUERIES=$queries LAMINA_OUT=$PWD/$O/rust_$d.txt LAMINA_DIALECT=$d harness run_parity_queries
    build/query "$tables" "$queries" 1 $([ "$d" = ch ] && echo clickhouse) > "$O/blood_$d.txt" 2> "$O/err.txt"
    # 1 says that a query failed, which some are meant to.
    [ $? -le 1 ] || { tail -3 "$O/err.txt"; bad=1; }
    echo "$(basename "$queries") $d: $(python3 -I tests/parity/compare.py "$queries" "$O/rust_$d.txt" "$O/blood_$d.txt" | cut -c1-600 | tee "$O/compare.txt")"
    awk '/ agree$/ { ok = $1 == $3 } END { exit !ok }' "$O/compare.txt" || bad=1
  done
}

queries() {
  tool query
  compare "$EVENTS;items=$F/items/0" tests/parity/pg.sql pg
  compare "$EVENTS;items=$F/items/0" tests/parity/ch.sql ch
}

# The usual queries leave some ties open, so a few rows may differ.
clickbench() {
  local q=tests/parity/clickbench.sql n=${2:-3}
  tool query
  LAMINA_TABLES=hits=$1 LAMINA_QUERIES=$q LAMINA_OUT=$PWD/$O/rust_hits.txt LAMINA_DIALECT=pg LAMINA_TRIES=$n harness run_parity_queries
  build/query "hits=$1" $q "$n" > "$O/blood_hits.txt" 2> "$O/err.txt" || { tail -3 "$O/err.txt"; bad=1; }
  python3 -I tests/parity/speed.py "$O/rust_hits.txt" "$O/blood_hits.txt"
  python3 -I tests/parity/compare.py $q "$O/rust_hits.txt" "$O/blood_hits.txt" | grep "^DIFF\|agree" | cut -c1-150
}

prune() { tool query; compare "$SORTED" tests/parity/prune.sql pg ch; }

mixed() {
  tool query
  local s="small,id:f64:t,path:ts_us"
  python3 -I tests/parity/generate_mixed.py "${1:-1}" "${2:-300}" events:id,small,num:ratio,price:kind,code,note:day,at s1:$s s2:$s s3:$s s4:$s > "$O/mixed.sql"
  compare "$EVENTS;$SORTED" "$O/mixed.sql" pg ch
}

types() {
  tool query
  python3 -I tests/parity/generate_types.py "${1:-1}" "${2:-500}" > "$O/types.sql"
  compare "$EVENTS" "$O/types.sql" pg ch
}

# one INPUT KEYS [COLUMN:OID,...]: the parts that both make of the same files, for a table with these columns
one() {
  local w=$O/ingest d; rm -rf "$w"; mkdir -p "$w/rust" "$w/blood"
  [ -z "$3" ] || export LAMINA_TYPES=$3
  LAMINA_IN=$PWD/$1 LAMINA_KEYS=$2 LAMINA_OUT=$PWD/$w/rust harness run_parity_ingest
  unset LAMINA_TYPES
  build/ingest "$PWD/$1" "$w/blood" ${2:+sort=$2} ${3:+types=$3} > "$O/ingest.txt" 2>&1 || { tail -3 "$O/ingest.txt"; bad=1; }
  [ "$(ls "$w/rust")" = "$(ls "$w/blood")" ] || { echo "$1 [$2]: other parts"; bad=1; }
  for d in "$w"/rust/*; do
    d=$(build/same "$d" "$w/blood/$(basename "$d")" | tail -1); echo "$(basename "$1") [$2]: $d"
    [[ $d == *" 0 differences"* ]] || bad=1
  done
}

ingest() {
  tool ingest; tool same
  local f
  for f in "$P"/*.parquet; do one "$f" ""; one "$f" small,t; done
  one "$P/v[12]_d*.parquet" f64,path
  one "$P" t,d,id
  one "$P" b,f16,ts_ns
  one "$P/v1_plain.parquet" i64,u8,small,d,i8,id
  one "$T/texts.parquet" i32,few few:701,b:16,i16:21,i32:23,i64:20,f64:701,d:1082,ts_us:1114,nothing:23
  one "$T/texts.parquet" u8 b:25,i8:25,u8:25,u16:25,u32:25,u64:25,f16:25,f32:25,double:25,day:25,ts_s:25,ts_ms:25,ts_ns:25,nothing:1114
}

casts() {
  tool casts
  python3 -I tests/parity/generate_casts.py "${1:-1}" "${2:-3000}" > "$O/casts.txt"
  LAMINA_IN=$PWD/$O/casts.txt LAMINA_OUT=$PWD/$O/casts_rust.txt harness run_parity_casts
  build/casts "$O/casts.txt" > "$O/casts_blood.txt" 2> "$O/err.txt" || bad=1
  paste "$O/casts.txt" "$O/casts_rust.txt" "$O/casts_blood.txt" | awk -F'\t' '{ n++; if ($(NF-1) != $NF) { if (++d <= 40) print } } END { print n-d " of " n " casts agree"; exit d > 0 }' || bad=1
}

equal() { diff -rq "$1" "$2" && echo "$3: same" || bad=1; }

merge() {
  tool ingest; tool rewrite; tool merge
  local w=$O/merge k=i64,u8,small,d,i8,id; rm -rf "$w"; mkdir -p "$w/in"
  {
    build/ingest "$PWD/$P/v1_plain.parquet" "$w/in" sort=$k
    build/rewrite "$w/in/0" "$w/want"
    build/merge "$w/split" 9000 $k "$w/in/0"
    build/merge "$w/one" 1000000 $k $(ls -d "$w"/split/* | sort -r)
    build/merge "$w/all" 1000000 "" "$F"/events/0 "$F"/events/1 "$F"/events/2
    build/merge "$w/small" 5000 "" "$w/all/0"
    build/merge "$w/again" 1000000 "" $(ls -d "$w"/small/* | sort -V)
  } > "$O/merge.txt" 2>&1
  equal "$w/want" "$w/one/0" "sorted parts, merged"
  equal "$w/all/0" "$w/again/0" "unsorted parts, split and merged"
}

server() {
  tool query; tool serve
  local t="$EVENTS;items=$F/items/0" d
  for d in "pg Postgres" "ch ClickHouse"; do
    set -- $d
    build/query "$t" "tests/parity/$1.sql" 1 $([ "$1" = ch ] && echo clickhouse) > "$O/want.txt" 2> "$O/err.txt"
    timeout 100 python3 -I tests/server/check.py build/serve "$t" "tests/parity/$1.sql" "$O/want.txt" "$2" || bad=1
  done
}

c=${1:-all}; shift
case $c in
  data) rm -rf "$O"; data;;
  queries|prune|mixed|types|casts|ingest|merge|server) data; "$c" "$@";;
  clickbench) mkdir -p "$O"; clickbench "$@";;
  all) data; queries; prune; mixed; types; casts; ingest; merge; server;;
  *) sed -n '2,12p' "$0"; exit 1;;
esac
[ $bad = 0 ] && echo "$c ok" || { echo "$c FAILED"; exit 1; }
