# CNPG deployment validation

> [!WARNING]
> **Legacy Format v1 (`0.3.x`) Documentation Only:** The CloudNativePG WAL streaming replication, switchover, and Barman backup/PITR validation runs documented below apply **only** to legacy Format v1 (`0.3.x`, `lamina.segments`, removed in `0.4.0`) and standard PostgreSQL tables.
>
> In **Format v2 (`0.4.x`)**, columnar part files under `$PGDATA/pg_lamina/` are written via POSIX file I/O and are **not WAL-logged**, so they are **not** replicated via streaming replication or recovered via WAL/Barman PITR or online backups during concurrent columnar writes. Supported backup for Format v2 (`0.4.x`) is an **offline/cold full `$PGDATA` snapshot** (including `$PGDATA/pg_lamina/`) with PostgreSQL shut down. See [Backup & replication](../../README.md#backup--replication).

## Candidate with grouped sums and distinct counts

The ARM64 PostgreSQL 17.11 image tagged `17.11-q10-pair-runs-0fde3c06` passed a two-node Oracle CNPG switchover. The original and promoted primaries each converted a 270,000-row heap. After WAL replay, both nodes returned the expected distinct count, row count, sum and average for every one of the 23 groups. Both temporary volumes were removed. [Pinned image](image-q10-pair-runs-v1.json) · [Verification and cleanup](../../benchmarks/cnpg/q10-pair-runs-switchover-v1.json)

The same pinned image also built the phone-model summary from an already converted 270,000-row table. Both nodes returned all 91 expected groups after WAL replay. Following promotion, the new primary converted a second heap and built a second summary. Both instances verified both summaries, and the temporary cluster and both volumes were removed. [Post-conversion switchover](../../benchmarks/cnpg/postconversion-phone-switchover-v1.json)

## Candidate with adaptive grouped distinct

The PostgreSQL 17.11 ARM64 image tagged `17.11-q9-group-pages-328e5a32` was tested on two separate Oracle workers. The primary converted a 270,000-row heap. Both instances reproduced all nine PostgreSQL group counts, including a NULL region and a region with only NULL user IDs. After a managed switchover, the promoted primary converted another 270,000-row heap. Both instances read both converted tables after WAL replay. The benchmark cluster and its two volumes were removed. [Image digest](image-q9-group-pages-v1.json) · [Switchover and query results](../../benchmarks/cnpg/q9-group-pages-switchover-v1.json)

## Add Lamina to an existing PostgreSQL 17 cluster

The [ARM64 image manifest](image-q10-pair-runs-v1.json) pins Lamina on stock CloudNativePG PostgreSQL 17.11. For a cluster on that base, set the existing Cluster's `spec.imageName` to the pinned Lamina image. The command below changes only that field. Use your existing registry pull credentials and your cluster's normal primary update procedure.

```sh
image=$(jq -r '.image' infra/cnpg/image-q10-pair-runs-v1.json)
kubectl -n "$namespace" patch cluster "$cluster" --type=merge \
  -p "$(jq -nc --arg image "$image" '{spec:{imageName:$image}}')"
kubectl -n "$namespace" get pods -l "cnpg.io/cluster=$cluster" \
  -o 'custom-columns=INSTANCE:.metadata.name,IMAGE:.spec.containers[?(@.name=="postgres")].image,READY:.status.containerStatuses[?(@.name=="postgres")].ready'
```

Once every PostgreSQL instance reports the target image and is ready, connect to the application database through the primary service. Install the extension and convert the selected heap. Conversion replaces that heap at commit. Applications then query the analytical table through `lamina.query`.

```sql
CREATE EXTENSION pg_lamina;
BEGIN;
SELECT lamina.convert_table('public.events', 'events');
SELECT * FROM lamina.query('SELECT count(*) AS rows FROM events');
COMMIT;
```

The earlier mixed-physical image converted a 300,000-row heap on Oracle ARM64. Both instances matched the original PostgreSQL results for indexed and unindexed distinct counts, grouped URL lengths, alternating filtered aggregates, and ordered queries with file ordering enabled and disabled before and after a managed switchover. On each instance, alternating two grouped queries reused both cached candidate sets after the first execution of each query. On both instances, the frequent-phrase distinct counts matched the heap. Resizing the row-selection cache preserved results. A repeated filtered count and minimum read zero bytes with the decoded cache enabled, and read data again after disabling it. The promoted primary then converted another 20,000 rows. Both instances returned 2,001 distinct values after WAL replay. With `lamina.parent_bucket_topk = on`, both instances also returned the same top group before and after promotion. [Switchover verification](../../benchmarks/cnpg/mixed-physical-switchover-v1.json)

In an earlier image upgrade, a two-instance stock cluster held a two-million-row heap before the rollout. Both instances preserved its PostgreSQL relation identity and data checksum across the image update. After conversion, both the primary and the WAL standby reproduced the original counts, sum and average from the 16 columnar segments. [Migration verification](../../benchmarks/cnpg/integer-totals-image-wal-v1.json)

The earlier [Q29 ARM64 image](image-q29-view-entry-v1.json) uses the same stock PostgreSQL base. On two separate nodes, its primary converted two million URL rows into 16 segments. Both instances ran inline host extraction and reproduced the heap's counts and minimum URLs, including groups for null, empty, unmatched and Unicode inputs. [Primary and standby verification](../../benchmarks/cnpg/q29-view-entry-image-wal-v1.json)

## Deployment history

The PostgreSQL 17.11 ARM64 image with footer extrema support passed a
two-instance CNPG switchover on Oracle. Both instances reproduced the date
and integer bounds from a 270,000-row PostgreSQL heap after conversion.
After promotion the new primary converted a second 270,000-row heap, and both
instances returned the original bounds for each table after WAL replay. To
deploy this build, use the manifest's `image` value for `spec.imageName`.
[Image digest](image-footer-extrema-v1.json) · [WAL replay, switchover and volume cleanup](../../benchmarks/cnpg/footer-extrema-switchover-v1.json)

The ARM64 Q9 candidate stores exact integer group/user pairs inside the converted segments. On two different Oracle workers, the primary and its WAL standby ran the published binary and reproduced every expected group from a 270,000-row heap, including the NULL group and a group containing only NULL users. Both readers used the same 3,657 segment-local pairs. After CNPG promoted the standby, the new primary converted another 140,000 rows and both instances matched the independent group counts. The test removed both temporary volumes. [Published image](image-q9-embedded-pairs-v1.json) · [Primary and standby verification](../../benchmarks/cnpg/q9-embedded-pairs-image-wal-v1.json) · [Post-promotion verification](../../benchmarks/cnpg/q9-embedded-pairs-promoted-image-wal-v1.json) · [Completed switchover and cleanup](../../benchmarks/cnpg/q9-embedded-pairs-switchover-v1.json)

The Q29 ARM64 image stores text-group counts, byte lengths and minima inside converted segments. In a two-instance Oracle CNPG cluster, both instances reproduced the five heap groups from a 270,000-row conversion before and after promotion. The promoted primary converted another 140,000 rows, and its standby reproduced that result after WAL replay. The test removed its cluster and both volumes. [Published image](image-q29-embedded-v1.json) · [Switchover results](../../benchmarks/cnpg/q29-embedded-switchover-v1.json)

The [text distinct ARM64 image](image-text-distinct-v1.json) uses a converted
text column's frequency summary to narrow grouped `COUNT(DISTINCT visitor)`
queries when it can prove the winning groups. On a two-node Oracle CNPG
cluster, the primary converted a 260,000-row PostgreSQL heap into two
segments. After WAL replay, both nodes ran the optimized query twice and
returned the original heap's exact top three, including a tie at first place.
[Primary and standby verification](../../benchmarks/cnpg/text-distinct-image-wal-v1.json)

On a two-CPU Oracle CNPG primary, the same image converted a 99,997,497-row
heap containing `userid` and `searchphrase` in 443 seconds. The same Q14 SQL
on the same converted table took 14.47 s with the optimization disabled and
2.14 s with it enabled (warm medians). All 16 executions returned the native
ClickHouse top ten. The tenth group had 7,572 distinct visitors and every
omitted group had at most 5,566 rows. This two-column trial used ClickHouse
for result verification and measured latency on PostgreSQL.
[Full-scale Q14 timings and results](../../benchmarks/cnpg/text-distinct-100m-v1.json)

The [subgroup frequency ARM64 image](image-group-count-proof-v1.json) uses counts
recorded when a bigint column was converted to reduce the work for grouped top counts.
Existing tables with that summary can use the new query path immediately. Original
ClickBench Q17 took 1.33 s in Lamina and 21.79 s in native ClickHouse on the same
full-width ARM64 dataset and CNPG pod. [Query and timings](../../benchmarks/research/q17-subgroup-frequency-cnpg-100m-v1.json)

On separate Oracle workers, the primary converted a two-million-row heap and the standby
replayed its 16 segments. Both executed the subgroup optimization and returned the same
three rows as the original heap. [Primary and standby verification](../../benchmarks/cnpg/group-count-proof-image-wal-v1.json)

The [group-limit-files ARM64 image](image-group-limit-files-v1.json) narrows
the scan to files that could contain a winning group. On original ClickBench
Q18, this skipped 752 of 763 files on a 99,997,497-row conversion. The warm
median was 9.92 ms for this image, 242.74 ms for the preceding image and
155.43 ms for native ClickHouse. Each engine ran twice in fresh sessions on
the same pod. ClickHouse independently checked the counts for every returned
group. [Paired measurements](../../benchmarks/research/q18-pruned-files-cnpg-100m-v1.json)

The primary converted a two-million-row heap under this image. Both the
primary and standby skipped 13 of its 16 files and returned the same three
groups as the heap. [WAL replay verification](../../benchmarks/cnpg/group-limit-files-image-wal-v1.json)

The [group-limit image manifest](image-group-limit-minima-v1.json) pins the
PostgreSQL 17.11 ARM64 build with exact row-group minima. Set
`lamina.integer_prepass = on` in the analytical session to enable it.
On a 99,997,497-row converted table, original ClickBench Q18 returned ten
fully counted groups in 273 ms warm. Native ClickHouse took 162 ms on the
same worker. [Full-width Q18 measurements](../../benchmarks/research/q18-unordered-footer-cnpg-100m-v1.json)

A two-node CNPG cluster pulled this digest, converted an existing
two-million-row heap into 16 segments, and replayed the conversion on the
standby. Both instances used the minima and returned the same ten groups as
the original heap. [Primary and standby verification](../../benchmarks/cnpg/group-limit-minima-image-wal-v1.json)

The two-instance ARM64 test cluster runs the predicate-pressure image pinned
in `cluster.yaml`. Following a supervised switchover, both instances read
the existing converted tables and reproduced the saved PostgreSQL results.
A fresh heap conversion also passed on both instances. On the primary,
repeating a selective scan skipped the empty segment and opened zero file
streams. Verification reports are listed in `image-predicate-pressure-v1.json`.

An additional ARM64 candidate supports segment-local ordered prefixes and
exact text distinct counts. Its registry digest and file checksums are in
`image-ordered-prefix-v1.json`. The ordered-prefix binary reproduced the
native PostgreSQL top ten on the CNPG primary and its WAL standby after
converting a 900,000-row heap. A fresh CNPG cluster pulled that digest,
installed the extension during bootstrap, converted a 300,000-row heap and
returned the expected ten rows. Its temporary volume was deleted. Full-width
ClickBench validation for this candidate is queued.

The image in `cluster.yaml` completed the 99,997,497-row, three-engine
comparison. It won 11 of 40 comparable queries against ClickHouse and 38
against TimescaleDB. The median per-query Lamina/ClickHouse latency ratio
was 1.96. See `benchmarks/research/predicate-pressure-three-engine-final-v1.json`.
The preceding cache-reuse build completed all 43 ClickBench queries on
99,997,497 rows. Across 40 comparable queries it won 7 against ClickHouse,
with a median per-query latency ratio of 2.38. An earlier three-engine build
beat TimescaleDB on 35 of 40 comparable queries. AMD64 remains untested.

A fresh backup of the cache-reuse image restored all three converted-data
fixtures and their segment hashes at the named recovery point. The restored
marker contained only the row committed before that point. See
`benchmarks/cnpg/recovery-cache-reuse-v1.json`. The previous encoded-image
recovery instance was hibernated to make room for this test.

The preceding encoded SUM/COUNT image passed forced primary-pod failover,
conversion after promotion, backup and named-point recovery. Results and
segment hashes are recorded in `benchmarks/cnpg/summary-v13.json`.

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
`pg-lamina-cnpg-test`, watching only that namespace. The release owns its CRDs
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
`pg-lamina-cert-manager`, Barman plugin v0.15.1 (chart 0.8.1) alongside the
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
healthy with `pg-lamina-1` primary. Retain this database for image-rollout tests.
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

The packed-sort image automatic failover passed: the verified `pg-lamina-2` test primary
was force-deleted, CNPG promoted `pg-lamina-1`, and recreated the removed pod
as a replica with a new UID. Both instances passed unchanged engine and upgrade
fixture hashes, packed-sort and NaN checks, and a fresh conversion with rollback,
Unicode, and null checks. See `benchmarks/cnpg/summary-v7.json`. The fresh-conversion
verifier was corrected for omitted null-valued JSON keys; its initial failed
assertion and corrected result are both retained. Latest-image backup/PITR has since passed as described below; earlier-image
restore evidence is unchanged.

The packed-sort image backup/PITR passed with backup `20261104T062425` on timeline 9
and target `lamina_packed_before_later_v1`. A separate cluster,
`pg-lamina-packed-pitr`, restored the committed conversion and rolled-back
heap, excluded the later conversion, and undid the later deletion. All target
segment hashes and the packed-sort/NaN engine oracle checks passed. PostgreSQL
timeline history independently records the named restore point; CNPG removed
the temporary recovery pod, so the original log-location assertion was corrected
and both verification reports retained. Evidence: `summary-v8.json` and
`verification-packed-pitr-v2.json` under `benchmarks/cnpg/`. The new 50 GiB
PVC/PV identifiers are preserved in `packed-pitr-pvc-v1.json` and
`packed-pitr-pv-v1.json` in the same directory.


The cache candidate `17.11-cache-35e68b71` is now deployed on both instances;
`cluster.yaml` pins its verified digest. Existing converted segment hashes,
SQL-upgrade fixtures, packed-sort/NaN results, positive count reuse, bounded
scan rewriting, and count correctness after early termination passed on primary
and replica. See `benchmarks/cnpg/summary-v9.json`. The operator completed the
rollout after standby validation; `primaryUpdateStrategy` was restored to
`supervised`. Forced failover, fresh conversion, backup and PITR have not been
repeated for this candidate; the preceding evidence applies to the packed-sort
image.

The completed 99,997,497-row comparison for this cache candidate executed all
43 ClickBench queries, with 40 semantically comparable queries. It beat
TimescaleDB on 37/40 and ClickHouse on 5/40; the median per-query latency ratio
to ClickHouse was 2.97. These are warm measurements, including positive count
reuse, and do not establish ClickHouse parity or cold-query performance.
The source report is
`benchmarks/clickbench/oracle-arm64-full/persistent-limited-scan-three-engine-v1.json`.

The ARM64 candidate `ghcr.io/justusepostgres/pg_lamina:17.11-grouped-lists-0e008d62@sha256:0ebbec57d933802d8ca58c4431b2c6c31655d3838cc39a8947eda7361f854a6f` passed fresh-cluster initialization, conversion
of 300,000 rows and exact grouped distinct, frequency and text ordering checks.
A separate 900,000-row conversion returned identical results on a primary and
its WAL standby. See `benchmarks/cnpg/grouped-lists-image-bootstrap-v1.json`
and `benchmarks/cnpg/grouped-lists-wal-v1.json`.

The ARM64 release in `infra/cnpg/image-tuple-deform-v1.json` includes the
single-pass heap tuple reader and conversion-time bigint frequency index.
Its primary and WAL standby returned the same indexed answer on 900,000 rows.
A separate CNPG cluster bootstrapped from that digest and converted 300,000
rows. See `benchmarks/cnpg/tuple-deform-wal-v1.json` and
`benchmarks/cnpg/tuple-deform-image-bootstrap-v1.json`.

### PostgreSQL 17 ARM64 image with filtered-column caching

Set `spec.imageName` to `ghcr.io/justusepostgres/pg_lamina:17.11-smallint-selection-a66445a4@sha256:ccbf659639f40d45736816841a93805262af0870e88f83893f33043c55f9160c`.
A fresh CNPG cluster loaded the extension and converted 300,000 existing rows.
On a primary and its WAL standby, the same binary returned identical results
from a 900,000-row conversion. This image uses a fixed 64 MiB decoded-selection
cache per backend when enabled. [Image manifest](image-smallint-selection-v1.json) ·
[Bootstrap test](../../benchmarks/cnpg/smallint-selection-image-bootstrap-v1.json) ·
[Replication test](../../benchmarks/cnpg/smallint-selection-wal-v1.json)

### PostgreSQL 17 ARM64 image with a configurable decoded-column cache

Set `spec.imageName` to `ghcr.io/justusepostgres/pg_lamina:17.11-q31-budget-guc-c5e2d85a@sha256:4505e5734ca4f9fc941c9d1d6398427426edd49d0e4d67425ca35ef00adc2105`.
When decoded-column caching is enabled, `lamina.decoded_selection_cache_mb`
sets its budget per PostgreSQL backend. The default is 64 MiB. A fresh cluster
converted 300,000 rows and applied a 256 MiB setting. The same extension binary
returned identical results on a primary and its WAL standby after a 900,000-row
conversion. [Image manifest](image-q31-budget-guc-v1.json) ·
[Bootstrap test](../../benchmarks/cnpg/q31-budget-guc-image-bootstrap-v1.json) ·
[Replication test](../../benchmarks/cnpg/q31-budget-guc-wal-v1.json)

### Signed integer frequency index

Use this PostgreSQL 17 ARM64 image to convert a heap with a frequency index on a
`smallint`, `integer`, or `bigint` column.

```yaml
spec:
  imageName: ghcr.io/justusepostgres/pg_lamina:17.11-q36-index-9b076f2f@sha256:1f92ba393aa88c9d8444751abcfb5319e58c410546b0689e80d7e83009e44670
```

A fresh CNPG cluster installed the extension during bootstrap, converted a
300,000-row heap and used the integer summary. The same binary also passed a
900,000-row conversion and query check on a primary and its WAL standby.
[Image manifest](image-q36-index-v1.json) ·
[Bootstrap test](../../benchmarks/cnpg/q36-index-image-bootstrap-v1.json) ·
[Replication test](../../benchmarks/cnpg/q36-index-wal-v1.json)

On two separate Oracle ARM workers, the same image converted an existing
99,997,497-row PostgreSQL heap containing the official ClickBench ClientIP
column in 317 seconds. After WAL replay, the standby matched the primary's
763 segment digests and all ten Q36 result rows matched the native ClickHouse
reference on both instances. The converted segments occupied 171,349,566
bytes. [100-million-row CNPG verification](../../benchmarks/cnpg/q36-index-official-100m-wal-v1.json)

The ARM64 selection-scan candidate was bootstrapped from its registry digest on
two CloudNativePG nodes. It converted a two-million-row PostgreSQL heap. After
WAL replay, both instances reproduced the heap's filtered count and sum. Each
instance reused its own session's row selection across all 16 segments. The
repeat count read zero Parquet bytes. The full-width ClickBench comparison for
this image is queued behind the preceding build's timing run.
[Candidate image](image-selection-scan-v1.json) ·
[Primary and standby verification](../../benchmarks/cnpg/selection-scan-image-wal-v1.json)

## Multiple integer frequency summaries

The PostgreSQL 17 ARM64 candidate accepts
`SET LOCAL lamina.integer_frequency_columns = '["userid","clientip"]'`
before converting an existing heap. A fresh two-instance CNPG cluster
converted 2 million rows. On separate nodes, both the primary and the WAL
standby returned the original heap's top ten for each column and reused
both summaries when queries alternated. The exact image binary also matched
ClickHouse on alternating Q16 and Q36 runs on a 99,997,497-row two-column
projection. [Image digest](image-multi-frequency-v1.json) ·
[Primary and standby verification](../../benchmarks/cnpg/multi-frequency-image-wal-v1.json) ·
[Scale comparison](../../benchmarks/research/multi-frequency-100m-arm-v1.json)
