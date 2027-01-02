# AGENTS.md

Guidelines for contributors and coding agents working on `pg_lamina`.

## Architecture Overview

`pg_lamina` is split into two layers:

- **`crates/lamina_core/`** — Pure-Rust, zero-PostgreSQL-dependency core formally verified with [Verus](https://github.com/verus-lang/verus). Owns correctness-critical storage, pruning, aggregation, and transaction-protocol logic:
  - `format.rs` — `ColType`, `ColEncoding`, `PartMeta` wire format and serialization/validation.
  - `codec.rs` — Varint, bitpacking, granule offsets, UTF-8 segment validation (`validate_utf8_segments_i32`), and `f64` total-order / NaN helpers.
  - `index.rs` — `PrimaryKeyIndex`, `ColumnZoneMaps`, `MarkEntry`, binary search, and range pruning.
  - `filter_zm.rs` — Zone-map predicate evaluation (`may_match_range`, `NaN` / `-0.0` soundness).
  - `agg.rs` — Overflow-checked aggregation kernels (`i64`/`i128` sums, zone-map fast-path proofs).
  - `writer_core.rs` — Granule encoding (`encode_f64_granule`, integer/string granule invariants).
  - `tx_protocol.rs` — 2PC commit/rollback/reconcile state transitions and `next_part_id` monotonicity.
- **`src/`** — PostgreSQL extension (`pgrx`), storage I/O (`format/`), native vectorized execution (`exec/`), catalog/reconcile (`reconcile.rs`, `native_store.rs`), and background worker (`bgworker.rs`).

## Formal Verification Rules (Mandatory)

1. **Keep verified logic in `crates/lamina_core` — never duplicate it in `src/`.**
   - When adding or modifying wire formats, codecs, granule offsets, zone-map/PK pruning, overflow-sensitive math, or transaction/reconcile state machines, put the pure logic in `crates/lamina_core` and call it from `src/`.
   - Do **not** bypass `lamina_core` with ad-hoc copies in `src/format/` or `src/exec/`.

2. **No proof cheating.**
   - `admit()`, `assume()`, and unverified `#[verifier::external_body]` shortcuts are **forbidden** in `crates/lamina_core`.
   - `scripts/verify-verus.sh` runs Verus with `--no-cheating` and scans `crates/lamina_core/src` for `admit(` / `assume(`. Do not weaken or bypass this script.

3. **Maintain and extend proofs when features change.**
   - **New encodings or `ColType` / `ColEncoding` variants:** Update `crates/lamina_core/src/format.rs` (and wire round-trip specs/tests) rather than shadowing enums in `src/`.
   - **New pruning / index structures** (zone maps, length zone maps, PK prefix lookups, bloom filters): Prove soundness (no false negatives: if a matching row exists in a granule, pruning must not skip it), including `NULL`, `NaN`, and `-0.0` edge cases.
   - **New `unsafe` decoding paths** (e.g. `StringArray::new_unchecked`, raw pointer/slice casts): Validate bounds, monotonicity, and UTF-8 invariants through a verified `lamina_core` helper before the `unsafe` call.
   - **New execution / aggregation paths:** Ensure overflow-checked arithmetic (`checked_add` / `i128` widening) and verify end-of-loop flushes on all buffered accumulators (e.g., `dict_agg.flush(...)` in `src/exec/group_by_fast.rs`).
   - **Catalog / commit / crash-recovery / reconcile changes:** Update `crates/lamina_core/src/tx_protocol.rs` specs and keep `src/reconcile.rs` and `src/native_store.rs` aligned with the verified state machine.

4. **Keep `lamina_core` pure.**
   - Do not add `pgrx`, filesystem I/O, or C FFI dependencies to `crates/lamina_core/Cargo.toml`.

## Required Verification Before Committing / Opening a PR

Run these checks locally (all must pass):

```bash
# 1. Formatting
cargo fmt --all -- --check

# 2. Verus formal verification (0 errors, 0 admit/assume)
bash scripts/verify-verus.sh

# 3. lamina_core unit & property tests
cargo test -p lamina_core --locked

# 4. pg_lamina unit tests (adjust pg17/pg18/pg19 to match your local PG)
bash scripts/cargo-local.sh test --lib --locked --no-default-features --features pg17

# 5. End-to-end native integration, upgrade, and crash-recovery suite
bash ci/test.sh
```

When changing storage layout (`format`), query execution (`exec`), pruning, or transaction/reconcile logic, also run the tiered Verus E2E suite against a freshly installed local build:

```bash
bash scripts/cargo-local.sh build --release --locked --no-default-features --features pg17
PG_MAJOR=17 bash scripts/install-local.sh
bash scripts/run-e2e-verus.sh
```

## PostgreSQL & Schema Compatibility

- **Multi-version PG support:** CI builds and tests PostgreSQL 17, 18, and 19. Guard version-specific `pg_sys` API differences with `#[cfg(feature = "pg17")]` / `#[cfg(not(feature = "pg17"))]` (e.g. `LockAcquireExtended` arity).
- **Extension upgrades:** Any change to `lamina.*` catalog tables or SQL functions requires updating `sql/pg_lamina--<version>.sql`, adding an upgrade script `sql/pg_lamina--<prev>--<version>.sql`, and verifying the upgrade path in `ci/test.sh`.
- **Metadata bundles (`part.bundle`):** Metadata files (`primary.idx`, `.mrk`, `.mm`, `.lmrk`, `.lmm`) may be packed inside `part.bundle` (`LPB1`) rather than stored as standalone files. Tests inspecting on-disk parts should read members via `helpers.read_part_member(...)` in `tests/e2e_verus/helpers.py`.
