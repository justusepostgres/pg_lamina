# CNPG deployment validation

Status: the two-instance ARM64 cluster now runs the packed-sort/NaN-safeguard
image recorded in `image-topk-nan-guard-v1.json`. Registry verification, existing-data rollout checks, and the engine fixture
passed on both primary and replica; see `benchmarks/cnpg/summary-v8.json`. The prior metadata-cache image
remains documented in `image-metadata-capacity-v1.json`. Both use a pinned PostgreSQL
17.11 base. ClickHouse performance parity remains incomplete. Latest-image failover and
named-point recovery passed; see the current summary. Native ARM integration does not by itself validate
the container or replication.

Package a verified build into fresh paths, preserving prior published-image evidence:

```
python3 scripts/package-cnpg-image.py \
  --manifest benchmarks/builds/datafusion55/column-codecs-arm-build.json \
  --layer .local/new-image-context/cnpg-extension-layer.tar \
  --report .local/new-image-context/image-build.json \
  --destination ghcr.io/justusepostgres/pg_lamina:17.11-column-codecs-bd861625
```

For the packed-sort and NaN safeguard candidate, also run the engine fixture
on the deployed image after the existing-data rollout checks:

```
python3 scripts/cnpg-test-upgrade.py --fixture engine --label packed-sort-v1 \
  --image-manifest infra/cnpg/image-topk-nan-guard-v1.json
```

This creates the dedicated `cnpg_engine_test` database once, derives native
PostgreSQL reference results before converting the source tables, and verifies
both primary and replica. Two aggregation cases must exercise packed spill
sorting at a 64 MiB execution budget; four floating-point cases check NaN,
infinity, NULL ordering and OFFSET. Subsequent runs use `--verify-only` with a
fresh label and may pass `--reference` to check unchanged segment hashes.
The image manifest must contain the published digest before this command runs.
The builder preflight is recorded in `benchmarks/cnpg/engine-fixture-preflight-v1.json`;
it does not substitute for testing the deployed primary and replica.

Use a distinct tag for a new artifact. The packager requires passed integration,
checks the ARM64 ELF header and artifact hash, and verifies SQL/control files
against the tested source manifest. It refuses existing output paths. The v2
packager reproduced the original layer byte-for-byte (see
`benchmarks/builds/datafusion55/cnpg-package-validation-v2.json`). It does not upload.

`Dockerfile` is the equivalent standard image recipe; its build context must
contain the generated `cnpg-extension-layer.tar` under that filename. No
source code, credentials, database rows, or build toolchain are in the layer;
it contains the extension shared library, control file and versioned SQL only.
The binary itself contains compiled project code.

The package is private. A registry pull secret is required; credentials are not
stored in this repository. Initial automatic review rejected a different personal
package destination. The user subsequently authorized this repository's package.

A separate task's namespace-scoped CNPG installation existed during initial
inspection, but was subsequently removed along with its CRDs. This test now
uses its own CNPG 1.30.1 operator (Helm chart 0.29.1) in
`pg-analytics-cnpg-test`, watching only that namespace. The release owns its CRDs
and admission webhooks. Do not delete shared CRDs while any other CNPG clusters
exist. The initial 1.28.4/chart 0.27.1 combination lacked EndpointSlice watch
permissions; it was replaced with the matched current release.

`cluster.yaml` pins the uploaded image digest and requests two 50 GiB volumes.
The primary and replica are constrained to the original non-benchmark nodes;
the active full-scale benchmark node and the separate pg-cache node are excluded.
Basic deployment and HA tests passed: 131073-row existing-table conversion,
replica query/segment-hash agreement, controlled switchover, rollback and new
conversion after promotion, and automatic failover after forced primary-pod
deletion. All committed table hashes match the pre-failure reference on both
instances; the lost pod was recreated as a replica. See
`benchmarks/cnpg/summary-v3.json` and its referenced evidence. Base backup,
point-in-time restore and SQL catalog upgrade now pass as described below.
A subsequent old-to-new binary image rollout passed for the tested pair; see
`benchmarks/cnpg/summary-v4.json`. Broader historical-format compatibility,
AMD64 and performance-at-scale validation remain open.
These low-request resources are for correctness validation, not performance
comparison. Check actual capacity and health before interpreting any results.

Recovery-test infrastructure is now installed: cert-manager v1.21.3 in
`pg-analytics-cert-manager`, Barman plugin v0.15.1 (chart 0.8.1) alongside the
operator, and the digest-pinned ARM64 RustFS test store in `backup-store.yaml`.
The store uses a separate 50 GiB PVC and a ClusterIP service; random credentials
exist only in the `backup-store` Kubernetes Secret. Run
`scripts/cnpg-init-backup-store.py` with the test kubeconfig to initialize/check
the bucket without writing credentials to disk. `object-store.yaml` and the
cluster plugin entry enable archiving. `base-backup.yaml` starts the recovery
base backup. This setup alone is not evidence of successful backup or PITR.
The first base backup completed successfully: Barman backup ID
`20261102T052940`, timeline 4, recorded in
`benchmarks/cnpg/base-backup-completed-v1.json`. `pitr-restore.yaml` restored it
to a separate single-instance cluster at `lamina_before_later_conversion_v1`.
PostgreSQL logs confirm stopping at that named point. The `pitr-*.sql` fixtures
and `scripts/cnpg-verify-pitr.py` passed: the earlier committed conversion and
rolled-back heap remain, a later conversion is absent, a later deletion is
undone, and every segment hash equals the pre-change reference. Evidence is in
`benchmarks/cnpg/verification-pitr-v1.json` and `pitr-recovery-v1.log`.
Both source instances also passed the pre-PITR catalog checks after the rollout.
The source intentionally retains the later test mutations; use the restored
cluster for the original `cnpg_events` fixture now. The restored cluster adds
one 50 GiB PVC; cleanup IDs are in `pitr-pvc-v1.json` and `pitr-pv-v1.json`.

SQL upgrade validation uses a separate `cnpg_upgrade_test` database.
`scripts/cnpg-test-upgrade.py --label sql-v1` creates the 0.1.0 SQL catalog,
converts 131073 rows across two segments, rolls back an upgrade and checks that
the version/function catalog is restored, then commits the upgrade to 0.2.0.
Existing hashes remain unchanged; the new sorted-conversion function creates
and queries a Unicode/null fixture. Both replicas agree before and after a
controlled switchover, and PUBLIC cannot execute the new function. Reports:
`upgrade-sql-v1.json` and `upgrade-after-switchover-v1.json`. Both SQL versions
use the current binary: this does not establish compatibility with data created
by an older binary or validate an image replacement. The source cluster is now
healthy with `pg-analytics-1` primary. Retain this database for image-rollout tests.
Enabling the plugin on the existing supervised cluster exposed an integration
issue: the old primary's instance manager reported `Unknown plugin` until its
pod was recreated with the sidecar. Promotion also encountered repeated status
resource-version conflicts. Evidence is saved as
`benchmarks/cnpg/barman-rollout-primary-v1.log`. Prefer configuring the plugin
at initial deployment; do not count this retrofit as a seamless rollout.

The idle builder and legacy benchmark CPU requests were resized in place from
1500m to 500m to make room for recovery tests; CPU limits and memory allocations
were preserved. Original pod specifications are recorded under `.local/cloud/`
as `builder-before-backup-resize.json` and
`legacy-benchmark-before-backup-resize.json`. Restore the CPU reservation before
using those workers for another measured run. The active full-scale benchmark
worker was not resized. Backup PVC/PV cleanup identifiers are recorded in
`benchmarks/cnpg/backup-store-pvc-v1.json` and `backup-store-pv-v1.json`.

Required acceptance evidence:

1. Image runs as the base-image postgres user; library loads and dependencies
   resolve; extension 0.2.0 installs in the application database.
2. Convert an existing heap with nulls/Unicode and enough rows for multiple
   segments, including sorted conversion and per-column codecs. Check results
   on primary and read-only replica independently.
3. Switchover, then forced primary loss; confirm committed data and segment
   hashes on the promoted instance. Verify subsequent conversion and queries.
4. Configure private backup storage, restore to a distinct cluster, and verify
   point-in-time recovery including committed and rolled-back conversions.
5. Verify extension SQL upgrade and image rollout. No on-disk format rewrite is
   currently needed for format version 1; future changes need an explicit policy.
6. Preserve manifests, image digests, operator/Postgres versions and test logs.
   Clean up only the project's test clusters/PVCs/operator/package after evidence
   is secured. Never delete the separate task's resources.

Official references:
- https://github.com/cloudnative-pg/postgres-containers
- https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/container_images.md
- https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry


Before the next binary image rollout, `upgrade-pre-binary-rollout-v1.json`
reverified the existing SQL-upgrade fixture and segment hashes on both
instances. `scripts/cnpg-test-upgrade.py --verify-only` now accepts
`--image-manifest` so a newly published digest can be checked against that
reference without replacing the original image evidence. It verifies the
cluster's desired image, both loaded library files, row/null/Unicode results,
and exact segment hashes. A changed-image check is reported as binary rollout
coverage, distinct from the original same-binary SQL catalog upgrade test.

The next ARM compilation succeeded, but its first installer invocation failed
because the wrapper did not export the Linux `pg_config` path. The preserved
artifact is hash-verified locally; installation was repaired without rebuilding.
That ARM suite subsequently passed, including 74 concurrent reads across 9
writer commits. Its publication and rollout completed and are recorded in
`image-partial-aggregation-v1.json`. Build wrappers now export the path
explicitly, and the installer resolves both destination directories before
copying, failing immediately on an invalid `pg_config`.


The earlier partial-aggregation rollout used the independently recorded
`image-partial-aggregation-v1.json` digest. The later metadata-cache rollout is
recorded in `image-metadata-capacity-v1.json` and `upgrade-metadata-rollout-v1.json`. The previous image and its
backup/PITR evidence are preserved in `image-build.json`; the PITR test cluster
continues to run that previous image. During the supervised rollout, the new
standby passed all existing-fixture queries and hashes before promotion. Two
CLI promotion attempts hit resource-version conflicts; a guarded atomic status
transition set the target primary, timestamp and switchover phase. CNPG then
completed the switchover and recreated the former primary with the new image.
Both instances passed `upgrade-binary-rollout-v1.json` against the pre-rollout
reference. No performance conclusion follows from this correctness test.

Latest-image automatic failover passed: the verified `pg-analytics-2` test primary
was force-deleted, CNPG promoted `pg-analytics-1`, and recreated the removed pod
as a replica with a new UID. Both instances passed unchanged engine and upgrade
fixture hashes, packed-sort and NaN checks, and a fresh conversion with rollback,
Unicode, and null checks. See `benchmarks/cnpg/summary-v7.json`. The fresh-conversion
verifier was corrected for omitted null-valued JSON keys; its initial failed
assertion and corrected result are both retained. Latest-image backup/PITR has since passed as described below; earlier-image
restore evidence is unchanged.

Latest-image backup/PITR passed with backup `20261104T062425` on timeline 9
and target `lamina_packed_before_later_v1`. A separate cluster,
`pg-analytics-packed-pitr`, restored the committed conversion and rolled-back
heap, excluded the later conversion, and undid the later deletion. All target
segment hashes and the packed-sort/NaN engine oracle checks passed. PostgreSQL
timeline history independently records the named restore point; CNPG removed
the temporary recovery pod, so the original log-location assertion was corrected
and both verification reports retained. Evidence: `summary-v8.json` and
`verification-packed-pitr-v2.json` under `benchmarks/cnpg/`. The new 50 GiB
PVC/PV identifiers are preserved in `packed-pitr-pvc-v1.json` and
`packed-pitr-pv-v1.json` in the same directory.
