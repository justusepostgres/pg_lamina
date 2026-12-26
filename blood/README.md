# pg_lamina in Blood

A rewrite of the extension in this repository in [Blood](https://github.com/anomalyco/blood).
Reference version: pg_lamina v0.5.1 (`85327d9`). Experimental: it runs as an extension of PostgreSQL 17, 18 and 19.

## Status

Each module is done only when its results match the Rust version on the same data.

| Rust | Blood | State |
|---|---|---|
| Part metadata, marks, bundle | `format`, `bundle` | Reads |
| Integers, Bool, F64, plain strings | `granule`, `part` | Reads, verified |
| Integer and string dictionaries | `dict`, `part` | Reads, verified |
| String length columns, granule spans | `part`, `dict` | Reads, verified |
| Zone maps | `exec/zones`, `plan/prune` | Verified |
| Token index | `tokens`, `exec/token_lookup` | Reads, verified |
| Primary index, bloom filters | `plan/prune` | Verified; float keys use zone maps only |
| Block cache | `cache` | Done |
| SQL parser (PostgreSQL and ClickHouse syntax) | `sql` | Done for the queries in `tests/parity` |
| Planner, filters, expressions, aggregates, top-k | `plan`, `exec` | Verified |
| Joins, subqueries, CTEs, windows, UNION, rollup, totals | `plan`, `exec` | Verified |
| Memory budget, EXPLAIN | `exec/run`, `engine` | Done; same limit and error text |
| `engine.sock` server | `engine/server`, `wire`, `catalogs`, `socket` | Done; same protocol, paths and limits. A query stops when its backend goes away |
| Writer: all encodings, dictionaries, token index, lengths, blooms, bundle | `write` | Verified: same bytes as Rust |
| Sorting, Parquet ingest | `ingest`, `write/order` | Verified on ClickBench and generated files; see below |
| Convert, append, triggers, delta tables, Parquet functions, query, profile, explain | `pg`, `ext` | Same results as Rust on PG 18 |
| Merging parts | `rewrite` | Same bytes as writing the rows at once |
| Compact, flush, reconcile, following DDL, partitions, crash recovery | `pg`, `partition`, `rewrite` | Same results as Rust on PG 18 |
| Background workers | `pg/workers`, `ext` | Reconciler and engine, tested through writes, kills and hard stops |
| Projections, rollups and sorted copies | `projection`, `pg/projections` | Same choices and answers as Rust on PG 18; some more queries use them |
| Foreign tables | `plan/stream`, `pg/scan`, `pg/foreign`, `ext/reader`, `ext/conditions` | Same rows, plans and errors as Rust on PG 18 |
| Upgrades from older versions | `ext/sql`, `pg/convert` | Rust's upgrade tests pass |
| PG 17 and 19 | `ext` | Rust's tests pass on both; same output as on 18 |

## Speed

ClickBench, 43 queries, 100M rows, 12 threads, best of 3, both engines in-process with warm files:

| Engine | Total |
|---|---|
| Rust v0.5.1 without its block cache | 12.97 s |
| Rust v0.5.1 with its block cache | 6.69 s |
| Blood | 2.87 s |

Runs differ by about 10%. Blood is still slower on some queries, mostly ones under 100 ms; Q28 (a regular expression
over every distinct referrer) is the largest: 1.08 s against 0.50 s.

## Check

    blood check && blood test
    blood build lamina.tools.inspect.main --release -o build/inspect
    build/inspect PART_DIR [COLUMN...]

`inspect` decodes every column. Integers must match the sums and null counts in their zone maps; strings must
match the row counts and byte totals stored in their dictionaries. All 105 ClickBench columns pass.

The writer is checked by reading a part that Rust wrote, writing it again and comparing the two after decompression:

    build/rewrite PART_DIR NEW_DIR && build/same PART_DIR NEW_DIR

On the ClickBench part (100M rows, 105 columns, 90 s to encode) all granules, zone maps, dictionaries and token indexes
are the same. One column is compressed with Zstd instead of LZ4, because each compressor's result on a sample decides that.

`tests/engine.sh` compares both engines on the same files, outside PostgreSQL:

    tests/rust/setup.sh        # clone and build the reference with the harnesses in tests/rust
    tests/engine.sh all        # or: queries, prune, mixed SEED COUNT, types SEED COUNT, casts SEED COUNT, ingest, merge, server
    tests/engine.sh clickbench PART_DIR    # time both on the table `hits`; "Speed" above adds the block cache to Rust

- `queries`: `pg.sql` (142) and `ch.sql` (44), over small tables written by the Rust version.
- `prune`: 200 random filters in both dialects over the generated files, sorted four ways. EXPLAIN showed that none of the
  first 120 reads more granules than Rust (12 read fewer). The other 80 are about months, years and other periods, which
  Blood turns into limits on the time itself.
- `mixed`: random queries that combine keys, filters and several aggregates. 2,600 of them agree in both dialects.
- `types`: random expressions of every type through subqueries, unions, groups, joins and windows. 6,000 of them agree in
  both dialects.
- `ingest`: Parquet files with every type, encoding, page version and codec; every value and zone map of the parts. Also
  tables whose types differ from the file's: text that means numbers or times, and either as text.
- `casts`: single values of those conversions, valid and broken. 390,000 of them agree.
- `merge`: merged parts are the same bytes as parts written at once.
- `server`: starts `serve` on a socket, compares its answers with those of `query`, then checks broken requests, limits,
  replaced and deleted parts, eviction and shutdown. A request that needs no scan takes about 0.06 ms on an idle machine.

`tests/damage.py` damages Parquet files and parts at random. Both tools must refuse them or read on, but never trap, crash
or hang (needs Python 3.14 for Zstd):

    python3 -I tests/damage.py parquet build/ingest 1 5000 build/engine/parquet/*.parquet
    python3 -I tests/damage.py part build/query 1 1000 events=FILE_WITH_QUERIES build/engine/tables/events/0

Two more files in `tests/parity` are for ClickBench data: `clickbench_ties.sql` settles the order of ties that the usual
queries leave open, and each row of `token_index.sql` holds two counts that must be equal, one from the token index and one
from a scan. Against the published ClickBench answers, 35 of 43 are identical and the other 8 differ only in which ties
come first.

`tests/pg` runs both versions as extensions.

    make && for n in rust blood; do tests/pg/cluster.sh install $n && tests/pg/cluster.sh start $n; done
    tests/pg/compare.sh                                 # every file in tests/pg/sql on both, and what differs
    python3 tests/pg/rust_e2e.py blood e2e_milestones --pg-major 18    # the Rust version's own end-to-end tests
    tests/pg/rust_suites.sh                             # its two larger suites, on both versions
    tests/pg/rust_sql.sh blood                          # its SQL tests that still apply to v0.5.1
    tests/pg/workers.sh blood                           # workers, a killed backend, a hard stop, a dropped database
    tests/pg/cancel.sh blood                            # timeouts and terminated backends, with and without the server
    tests/pg/regress.sh blood                           # rights, failures and races, which the comparison does not show
    tests/pg/trap.sh                                    # a bug in the engine does not stop other sessions; builds a copy with one
    tests/pg/foreign_speed.sh blood
    tests/pg/dump.sh blood                              # what pg_dump and a restore keep; the same as in Rust
    tests/pg/versions/run.sh                            # the same on PostgreSQL 17 and 19, in a container

145 of Rust's 148 end-to-end tests pass. The other three expect a join to exceed a budget of 1 MB, but here it fits:
the text it only filters by is not kept. Of the two larger suites, `e2e_bug_hunt` passes completely (253 tests), and in
`e2e_verus` 164 of 183 pass, and 165 in Rust: one expects the name of a file in an error message. Both
suites want `-c shared_preload_libraries=pg_lamina -c lamina.sql_dialect=postgres` for the clusters. The SQL tests need `-c shared_preload_libraries=pg_lamina` after `cluster.sh
start blood`. All pass, including the upgrades from 0.3.1 and 0.4.1. Two checks are left out: they expect column lists in
`FROM t AS e(x)` to be refused, which work here.

A cancelled query, foreign scan, conversion or compaction stops within 0.1 s, in the server too. In Rust, compacting 6M rows took 2 s to
stop, and queries inside the backend run to their end. Ingesting a Parquet file of 100M rows usually stops within 1 s, and
within 4 s in the middle of a large text column; Rust went on for over a minute, until the machine ran out of memory.

A join hands its rows on in pieces, so its result needs no memory by itself. A join of 300,000 rows that finds 2.25 billion
pairs takes 7.6 s here; Rust runs out of its budget.

Foreign scans of a 5M-row table take between a half and three quarters of Rust's time; small lookups take the same.

## Where Blood answers differ on purpose

- `greatest` and `least` give NULL if an argument is NULL in the ClickHouse dialect. Rust's comments say the same, but it
  returns the second argument.
- A timestamp cast to text has a space between date and time, as in PostgreSQL. Rust writes a `T`.
- `ORDER BY x` where `x` names a number in the select list sorts by it. Rust takes the number for a position and fails.
- `quantile`, `median` and `uniq` are exact; Rust estimates them.
- In the ClickHouse dialect, `avg(x + 1)` is right even if `x + 1` exceeds 64 bits. Rust fails with "bigint out of range".
- Dates and times that leave their type are errors, or NULL in the lenient casts of the ClickHouse dialect. Rust wraps around:
  `d::timestamp` of a date in the year 5874867 is one in 29327.
- Window sums of floats that overflow are errors, as in PostgreSQL and in plain sums. Rust returns Infinity.
- In the PostgreSQL dialect `.` matches a line break in all regular expressions, as in PostgreSQL. In Rust it depends on
  which code runs the query.
- `x::float8 / 0` is an error in the PostgreSQL dialect, as in PostgreSQL. Rust returns Infinity.
- Projections also answer GROUPING SETS and queries that reuse a select alias, which Rust refuses with an error.
- Work that a DDL command triggers runs with a fixed `search_path`.
- Reading a heap, computing the defaults of its new columns and emptying it after `append_table` happen with the rights of
  the heap's owner, as in `VACUUM` or `REFRESH MATERIALIZED VIEW`. The owner therefore needs USAGE on the schema.
- A foreign table needs an owner whom the row-level security of the heap does not bind, since its policies are not applied to
  the columnar copy.

## Notes for the next change

- A foreign scan is a query, `SELECT columns FROM table WHERE ...`, whose text `ext/conditions.c` writes from the conditions
  that mean the same here as in PostgreSQL. One thread per scan runs it and takes turns with the backend, so the two never
  run at once and the backend's thread is the only one to call PostgreSQL.

- Catalogs from older versions work for reading and converting; appending asks for `ALTER EXTENSION pg_lamina UPDATE`.
- A projection's plan is derived from its SQL every time. The catalog's `rollup_spec` stays NULL, so the Rust version
  has to refresh projections made here before it can use them.
- A projection whose query does not suit the table's columns any more becomes `invalid`; one that fails for another reason,
  like the memory limit, becomes `stale` and is made again when the table is compacted or rebuilt. Neither is used for
  answers, and the table itself is brought up to date. In Rust failures of the second kind stop the reconcile.
- A derived table is materialised before the outer query runs, so a large one needs a lot of memory. Inline simple ones.
- The server keeps 16 sets of opened tables, each with its own copy of the part metadata. A trap (a bug in the engine)
  ends the server process within a second. Queries that ran in it then run in their backends, and the postmaster starts it
  again; whoever started `serve` by hand has to do so again.
- Databases must have the encoding UTF8; everything else is refused, SQL_ASCII too, whose text can be in any encoding.
- Tables without parts are refused ("table has no data").
- Parquet ingest is compared part by part with Rust's: the 100M-row ClickBench file sorted by its five keys, and files
  with every type, encoding, page version and codec, Brotli too. `schema_table` can ask for other types than the file's.
- Ingest is not faster than Rust yet. Without the three long text columns and without sorting, two runs each on a busy
  machine took 114 s and 161 s in Rust, 126 s and 133 s in Blood.
- The development machine has faulty memory (no ECC). Two of its large rewrites stored text with single flipped bits
  (one `url`, two `referer` values), and a cached copy of a reference file that nothing here writes to was found to
  differ from the disk in two bits. Compare with `same` after large rewrites, find the values with `worddiff`, and
  repeat the timing and parity runs on a sound machine before relying on them.
