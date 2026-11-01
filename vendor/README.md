# DataFusion physical-plan patch

`datafusion-physical-plan` is the crates.io Apache DataFusion 50.3.0 source,
retaining its Apache-2.0 LICENSE.txt and NOTICE.txt. Cargo patches only this crate;
other DataFusion crates remain pinned to 50.3.0.

Local change in `src/topk/mod.rs`: when a TopK memory reservation fails, compact
the surviving rows once and retry before reporting exhaustion. This addresses
slices retaining large backing buffers while the ordinary row-count compaction
threshold has not fired. It does not raise the memory budget or suppress a second
allocation failure. The new regression test uses 128 visible rows backed by a
1 MiB array under a 64 KiB tracked pool, retaining only the smallest ten values.

This is a local experimental patch, not an upstream release or upstream-approved
fix. Keep its effect and correctness covered when upgrading DataFusion.

The reviewable delta is [topk-memory-pressure.patch](topk-memory-pressure.patch).
All three `topk::tests` passed using the vendored crate's standalone lockfile.
The installed extension additionally passed integration/snapshot tests and 100
independent-result Q33 trials using the project's root lockfile. TopK compaction
alone did not resolve Q40; the additional changes below address that path.

## Repartition and grouped string emission

[repartition-view-compaction.patch](repartition-view-compaction.patch) compacts
StringView/BinaryView backing buffers on a failed repartition reservation and
retries once. Hash partitioning can otherwise retain all input bytes in each
output through shared view references. Budget remains unchanged; a second failure
still propagates. The regression exercises a tiny UTF-8/null slice backed by a
large buffer under a 64 KiB pool. All 15 repartition tests passed.

[group-view-partial-emission.patch](group-view-partial-emission.patch) fixes an
independent indexing bug in partial emission of grouped string values. After
draining preceding completed buffers, the retained buffer is at index zero.
The old code reused its pre-drain index, producing wrong strings or a bounds
panic. A five-value regression demonstrated the wrong third value before the
fix; all six related string-view tests pass after the fix.

The combined implementation passed 100/100 Q40 trials at 256 MiB across greedy
and fair memory policies, all 43 adapted ClickBench validation queries, extension
integration/snapshot tests, and clippy. This is partition-zero evidence, not proof
of arbitrary workload memory stability or performance parity.

Original and patched file hashes are in [patch-manifest.json](patch-manifest.json).
Run the focused upstream tests with `bash scripts/test-engine-patches.sh`.
