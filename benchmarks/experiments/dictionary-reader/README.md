# Rejected broad dictionary-string experiment

This experiment is **not part of the active build**. Production source hashes
were checked against the preceding LZ4 comparison before reinstalling that build.

The first implementation changed all string fields in the query-local table
schema to Dictionary<Int32, Utf8>. DataFusion's Parquet schema-coercion helper
ignored dictionaries, so it decoded strings and converted them afterward. The
[adapter-only sweep](../../clickbench/dictionary-strings-adapter-partition-0.json)
completed all 43 queries but regressed the string-heavy queries.

The second implementation patched `datafusion-datasource-parquet` 50.3.0 to
request dictionary arrays directly from the Arrow reader. It also disabled
StringView coercion and included the representation flag in metadata/statistics
cache invalidation. The [direct-reader sweep](../../clickbench/dictionary-strings-partition-0.json)
finished 43 attempts, with 42 executing and Q40 failing its existing 256 MiB
memory pool. The error was a 33.1 MiB RepartitionExec allocation with only
27.3 MiB remaining. Query outputs were not independently validated; this is an
execution/resource experiment, not a correctness result.

Substantial unrelated system load began during the direct-reader sweep: a Java
application used about three CPU cores and 4.3 GiB resident memory. That
application was left running. The timing samples must not support performance
claims. The explicit DataFusion pool exhaustion independently establishes that
this broad dictionary mode does not preserve the previous Q40 resource behavior.

`implementation.tar.gz` preserves the experimental root Cargo files, all root
Rust sources, the Parquet reader dependency (with upstream license/notice), and
the sweep script. SHA256:
`009a2e595b4ca2e88b9a1dedd50d4b23e9e1ff17a618b1b72ec04736c8392dbc`.
To reproduce, extract into a **separate copy** of this repository (it overwrites
Cargo and source files), build/install in an isolated PG17 test cluster, prepare
the documented ClickBench partition, and run the archived sweep script. Its
`analytics.dictionary_strings` flag defaults off; on selects the experiment.
The main repository's physical-plan patches are still required.

Any future dictionary path needs column/cardinality selection and bounded
fallbacks, plus independent validation and clean timing. It should not request
dictionaries for every string column indiscriminately. No production behavior
or performance claim changes as a result of this experiment.

Restoration verification: the release build completed; installed and built
libraries have the same SHA256
`ce8ae5366492ce9909c278d414303e87f68b3bd7a72ca525e057c63bd61f5585`.
Conversion/integration tests (including mixed Zstd/LZ4 data) and the concurrent
commit/repeatable-read cache suite passed after reinstalling. All root Rust
source hashes match `persistent-partition-0-codec-lz4.json`.
