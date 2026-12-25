# Releasing pg_lamina

## Continuous integration

`.github/workflows/ci.yml` runs on pull requests, pushes to `main`, tag pushes (`v*`),
and manual workflow dispatches across **PostgreSQL 17, 18, and 19** on both `x86_64`
(`amd64`, `ubuntu-24.04`) and `aarch64` (`arm64`, `ubuntu-24.04-arm`):

- **`verus`**: Runs `bash scripts/verify-verus.sh` on `crates/lamina_core` (`verus --no-cheating`, zero `admit`/`assume`).
- **`native-ubuntu` (`pg` 17/18/19 × `amd64`/`arm64`)**: Installs PostgreSQL 17, 18, or 19
  from PGDG `noble-pgdg`, validates formatting and release compilation (`--locked` with
  `--no-default-features --features pg<major>`), runs `ci/test.sh` (Rust unit tests, native SQL
  integration tests, `0.4.0 -> 0.4.1` and `0.3.1 -> 0.4.0 -> 0.4.1` upgrade tests, and
  single-node immediate-stop crash recovery on the same `$PGDATA`), packages `pg_lamina-v<version>-pg<major>-ubuntu24.04-<arch>.tar.gz`
  via `ci/package-ubuntu.sh`, checks `ldd` shared library dependencies, and smoke-tests
  installing from the tarball.
- **`container` (`pg` 17/18/19 × `linux/amd64`/`linux/arm64`)**: Builds `packaging/Dockerfile`
  with `PG_MAJOR` against the multi-arch CloudNativePG Bookworm base images (running
  `ci/test.sh` in the build stage) and validates the runtime image with
  `ci/smoke-image.sh`. Build tools remain confined to the build stage; the runtime
  image runs as the base image's PostgreSQL user.

## Publish a release or release candidate

1. Merge the intended code into `main` and wait for all `native-ubuntu` and `container`
   CI jobs to pass.
2. Confirm `LICENSE` exists and `Cargo.toml` (`version`, `license`) agrees with
   `pg_lamina.control` (`default_version`).
3. Create and push an annotated tag from that tested commit on `origin/main`:

   ```sh
   git tag -a v0.4.1 -m "pg_lamina 0.4.1"
   git push origin v0.4.1
   ```

   For a release candidate, use `v0.4.1-rc.1` instead.
4. The tag workflow rebuilds and tests all 6 native Ubuntu 24.04 combinations and all 6
   container combinations, verifies tarball and image transfer checksums in the `release`
   job, publishes per-arch GHCR images plus the multi-arch manifests
   `ghcr.io/justusepostgres/pg_lamina:<version>-pg17`,
   `ghcr.io/justusepostgres/pg_lamina:<version>-pg18`, and
   `ghcr.io/justusepostgres/pg_lamina:<version>-pg19`, and attaches:
   - `pg_lamina-v<version>-pg{17,18,19}-ubuntu24.04-amd64.tar.gz`
   - `pg_lamina-v<version>-pg{17,18,19}-ubuntu24.04-arm64.tar.gz`
   - `SHA256SUMS`
   - `image.txt` (multi-arch manifests and pinned per-arch digests for PG 17, 18, and 19)
   - `extension-sha256.txt` (`amd64` and `arm64` `pg_lamina.so` checksums for PG 17, 18, and 19)
5. Confirm the GitHub release (or prerelease for `-rc.N`) is published with all assets.
   A tag appearing in Git is not evidence of a successful release; the `release` job and
   GitHub release assets must also exist.

Tags must match `vX.Y.Z` or `vX.Y.Z-rc.N`, agree with the source's base version,
and point to a commit in `main`. RC releases are marked prerelease and never update
`latest`. Published version tags must not be moved or reused for different artifacts;
bump the patch version or create a new RC instead.

## Repository setup

Enable GitHub Actions. The publishing job uses `GITHUB_TOKEN` with
`packages: write` and `contents: write`; pull-request and branch builds have read-only
permissions and do not log in to GHCR. If the GHCR package was originally created
manually, grant this repository Actions access under the package settings.
GHCR package visibility is configured in GitHub Package Settings; workflow publication
does not change it.

This pipeline does not run ClickBench or certify CloudNativePG failover/PITR at scale.

## Local checks

```sh
python3 ci/test-release-version.py
cargo fmt --all -- --check

# Native Ubuntu 24.04 build, test, and tarball check (set PG_MAJOR=17, 18, or 19)
PG_MAJOR=17
PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config \
  cargo build --release --locked --no-default-features --features "pg${PG_MAJOR}"
sudo env PG_MAJOR="$PG_MAJOR" PGRX_PG_CONFIG_PATH="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config" bash scripts/install-local.sh
PG_BIN="/usr/lib/postgresql/${PG_MAJOR}/bin" bash ci/test.sh
PG_MAJOR="$PG_MAJOR" bash ci/package-ubuntu.sh

# Container build and smoke check (for host architecture)
docker build -f packaging/Dockerfile --build-arg PG_MAJOR=17 -t pg-lamina-local .
bash ci/smoke-image.sh pg-lamina-local 17
```
