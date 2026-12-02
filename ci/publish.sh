#!/usr/bin/env bash
set -Eeuo pipefail

version=$(python3 ci/release-version.py "$RELEASE_TAG")
read -r -a pg_versions <<< "${PG_VERSIONS:-17 18 19}"
sha256sums="release-artifacts/SHA256SUMS"
[[ -f "$sha256sums" ]] || { echo "Missing $sha256sums" >&2; exit 1; }

release_files=()
for pg in "${pg_versions[@]}"; do
  for arch in amd64 arm64; do
    tarball="release-artifacts/pg_lamina-v${version}-pg${pg}-ubuntu24.04-${arch}.tar.gz"
    [[ -f "$tarball" ]] || { echo "Missing $tarball" >&2; exit 1; }
    release_files+=("$tarball")
  done
done

(cd release-artifacts && sha256sum --check SHA256SUMS)

mkdir -p release-artifacts
: > release-artifacts/image.txt
: > release-artifacts/extension-sha256.txt

tmp_ext="release-artifacts/.ext-extract"
rm -rf "$tmp_ext"
mkdir -p "$tmp_ext"
trap 'rm -rf "$tmp_ext"' EXIT

image_lines=""
tarball_lines=""

for pg in "${pg_versions[@]}"; do
  image="ghcr.io/${GH_REPO,,}:${version}-pg${pg}"

  # Only reuse a previously published tag if it points to the exact tested image.
  for arch in amd64 arm64; do
    arch_image="${image}-${arch}"
    docker tag "pg-lamina-ci:${SOURCE_SHA}-pg${pg}-${arch}" "$arch_image"
    local_id=$(docker image inspect "$arch_image" --format '{{.Id}}')
    if docker manifest inspect "$arch_image" >/dev/null 2>&1; then
      docker pull --platform "linux/${arch}" "$arch_image"
      remote_id=$(docker image inspect "$arch_image" --format '{{.Id}}')
      [[ "$remote_id" == "$local_id" ]] || { echo "Version tag $arch_image already contains a different image" >&2; exit 1; }
    else
      docker push "$arch_image"
    fi
  done

  amd64_digest=$(docker buildx imagetools inspect "${image}-amd64" --format '{{.Manifest.Digest}}')
  arm64_digest=$(docker buildx imagetools inspect "${image}-arm64" --format '{{.Manifest.Digest}}')
  [[ "$amd64_digest" == sha256:* && "$arm64_digest" == sha256:* ]]

  if docker buildx imagetools inspect "$image" >/dev/null 2>&1; then
    raw_index=$(docker buildx imagetools inspect --raw "$image")
    grep -q "$amd64_digest" <<<"$raw_index" || { echo "Existing manifest $image does not match amd64 digest $amd64_digest" >&2; exit 1; }
    grep -q "$arm64_digest" <<<"$raw_index" || { echo "Existing manifest $image does not match arm64 digest $arm64_digest" >&2; exit 1; }
  else
    docker buildx imagetools create -t "$image" "${image}-amd64" "${image}-arm64"
  fi

  digest=$(docker buildx imagetools inspect "$image" --format '{{.Manifest.Digest}}')
  [[ "$digest" == sha256:* ]]
  pinned="ghcr.io/${GH_REPO,,}@${digest}"

  printf '%s\n' \
    "$image" \
    "$pinned" \
    "${image}-amd64" \
    "ghcr.io/${GH_REPO,,}@${amd64_digest}" \
    "${image}-arm64" \
    "ghcr.io/${GH_REPO,,}@${arm64_digest}" >> release-artifacts/image.txt

  for arch in amd64 arm64; do
    cid=$(docker create --platform "linux/${arch}" "pg-lamina-ci:${SOURCE_SHA}-pg${pg}-${arch}")
    docker cp "$cid:/usr/lib/postgresql/${pg}/lib/pg_lamina.so" "$tmp_ext/pg_lamina-container-pg${pg}-linux-${arch}.so"
    docker rm "$cid" >/dev/null
    (
      cd "$tmp_ext"
      sha256sum "pg_lamina-container-pg${pg}-linux-${arch}.so"
    ) >> release-artifacts/extension-sha256.txt
  done

  tarball_lines+="- PostgreSQL ${pg}: \`pg_lamina-v${version}-pg${pg}-ubuntu24.04-amd64.tar.gz\`, \`pg_lamina-v${version}-pg${pg}-ubuntu24.04-arm64.tar.gz\`"$'\n'
  image_lines+="- PostgreSQL ${pg}: \`$image\` (pinned: \`$pinned\`)"$'\n'
done

rm -rf "$tmp_ext"
trap - EXIT

base_version=${version%%-*}
cat > release-artifacts/notes.md <<NOTES
PostgreSQL 17, 18, and 19 columnar analytics extension, built from commit $SOURCE_SHA.

### Ubuntu 24.04 Prebuilt Packages (PostgreSQL 17, 18, 19)
${tarball_lines}- \`SHA256SUMS\` (SHA-256 checksums for all tarballs)

### Container Images (Multi-Arch Linux amd64 & arm64)
${image_lines}
Platforms: Linux amd64 (\`x86_64\`) and Linux arm64 (\`aarch64\`) across PostgreSQL 17, 18, and 19. SQL extension: \`pg_lamina\` (version ${base_version}).

Validated on all PostgreSQL versions and both architectures: formatting, release compilation, PostgreSQL integration tests, crash recovery, logical backup/restore, streaming replication/promotion, Ubuntu 24.04 tarball installation + \`ldd\` check, and container smoke tests.
These checks do not establish ClickHouse performance parity or CNPG recovery at scale.

See the README for installation and usage. No \`latest\` tag is published for release candidates.
NOTES

args=()
if [[ "$version" == *-rc.* ]]; then args+=(--prerelease --latest=false); fi
if ! gh release view "$RELEASE_TAG" >/dev/null 2>&1; then
  gh release create "$RELEASE_TAG" --verify-tag --title "pg_lamina $version" \
    --notes-file release-artifacts/notes.md "${args[@]}" \
    "${release_files[@]}" "$sha256sums" \
    release-artifacts/image.txt release-artifacts/extension-sha256.txt
fi
