#!/usr/bin/env bash
set -Eeuo pipefail
version=$(python3 ci/release-version.py "$RELEASE_TAG")
image="ghcr.io/${GH_REPO,,}:${version}-pg17"
# Only reuse a previously published tag if it points to this exact tested image.
docker tag "pg-lamina-ci:$SOURCE_SHA" "$image"
local_id=$(docker image inspect "$image" --format '{{.Id}}')
if docker manifest inspect "$image" >/dev/null 2>&1; then
    docker pull "$image"
    remote_id=$(docker image inspect "$image" --format '{{.Id}}')
    [[ "$remote_id" == "$local_id" ]] || { echo 'Version tag already contains a different image'; exit 1; }
else
    docker push "$image"
fi
digest=$(docker image inspect "$image" --format '{{index .RepoDigests 0}}')
[[ "$digest" == ghcr.io/*@sha256:* ]]
mkdir -p release-artifacts
printf '%s\n' "$image" "$digest" > release-artifacts/image.txt
docker run --rm --entrypoint sha256sum "$image" /usr/lib/postgresql/17/lib/pg_lamina.so > release-artifacts/extension-sha256.txt
cat > release-artifacts/notes.md <<NOTES
PostgreSQL 17 columnar analytics extension, built from commit $SOURCE_SHA.

Image: \`$image\`

Pinned image: \`$digest\`

Platform: Linux ARM64. SQL extension: \`pg_lamina\` (version 0.2.0).

Validated: formatting, release compilation, PostgreSQL integration, crash recovery,
logical backup/restore, streaming replication/promotion, and final-container smoke test.
These checks do not establish ClickHouse performance parity or CNPG recovery at scale.

See the README for installation and usage. No \`latest\` tag is published for release candidates.
NOTES
args=()
if [[ "$version" == *-rc.* ]]; then args+=(--prerelease --latest=false); fi
if ! gh release view "$RELEASE_TAG" >/dev/null 2>&1; then
    gh release create "$RELEASE_TAG" --verify-tag --title "pg_lamina $version" \
        --notes-file release-artifacts/notes.md "${args[@]}" \
        release-artifacts/image.txt release-artifacts/extension-sha256.txt
fi
