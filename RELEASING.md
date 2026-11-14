# Releasing pg_lamina

## Continuous integration

`.github/workflows/ci.yml` runs on pull requests, pushes to `main`, and manual
workflow dispatches. It builds a Linux ARM64 PostgreSQL 17 image directly from
the checked-out source with locked Cargo dependencies. Formatting, compilation,
integration tests, crash recovery, logical backup/restore, streaming replication,
promotion, and a smoke test of the final container must pass.

The final container uses the digest-pinned CloudNativePG PostgreSQL base. Build
tools are confined to the build stage. The runtime image contains the extension
library and SQL files and runs as the base image's PostgreSQL user.

## Publish a release candidate

1. Merge the intended code into `main` and wait for CI to pass.
2. Confirm `Cargo.toml` and `pg_lamina.control` agree on the base version.
3. Create and push an annotated tag from that tested commit:

   ```sh
   git tag -a v0.2.0-rc.1 -m "pg_lamina 0.2.0 release candidate 1"
   git push origin v0.2.0-rc.1
   ```

4. The tag workflow rebuilds and tests that source, then transfers the tested
   image to a separate publishing job. It verifies the transfer checksum before
   publishing `ghcr.io/justusepostgres/pg_lamina:0.2.0-rc.1-pg17`.
5. Confirm the GitHub prerelease includes the image digest and extension checksum.
   Use the digest for deployment. A tag appearing in Git is not evidence of a
   successful release; the publishing job and GitHub release must also exist.

Tags must match `vX.Y.Z` or `vX.Y.Z-rc.N`, agree with the source's base version,
and point to a commit in `main`. RC releases never update `latest`. Stable tags
use the same validation path. Published version tags must not be moved or reused
for different images; create a new RC instead. Release reruns only reuse an
existing image when its configuration digest matches the tested image.

## Repository setup

Enable GitHub Actions. The publishing job uses `GITHUB_TOKEN` with
`packages: write` and `contents: write`; pull-request builds have read-only
permissions and do not log in to GHCR. If the package was originally created
manually, grant this repository Actions access under the package settings.
Package visibility is configured in GHCR; publication does not change it.

Only ARM64 images are currently built. AMD64 requires its own native build and
test job before adding a multi-platform manifest. This pipeline does not run
ClickBench or certify CloudNativePG failover/PITR at scale.

## Local checks

```sh
python3 ci/test-release-version.py
cargo fmt --all -- --check
docker build -f packaging/Dockerfile -t pg-lamina-local .
bash ci/smoke-image.sh pg-lamina-local
```

Run the image build on ARM64. The Docker build runs database tests in its isolated
build stage and does not connect to a developer's PostgreSQL instance.
