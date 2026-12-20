#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

VERUS_VERSION="0.2026.12.13.c2ee748"
VERUS_TAG="release/${VERUS_VERSION}"
REQUIRED_RUST="1.100.1"
VERUS_CACHE_ROOT="${VERUS_HOME:-${HOME}/.verus}"
INSTALL_DIR="${VERUS_CACHE_ROOT}/${VERUS_VERSION}"

os=$(uname -s)
arch=$(uname -m)
case "${os}:${arch}" in
  Darwin:arm64)
    PLATFORM="arm64-macos"
    RUST_TARGET="aarch64-apple-darwin"
    EXPECTED_SHA256="cd4dadc450ecead8bc9b52a7e14f8da43d9d38d4fc57f157a23fc06a08afa6e3"
    ;;
  Darwin:x86_64)
    PLATFORM="x86-macos"
    RUST_TARGET="x86_64-apple-darwin"
    EXPECTED_SHA256="70042d176161d91590d1fc5ba785dcc510ae02ffeec040948108c99a96d2c4ef"
    ;;
  Linux:x86_64|Linux:amd64)
    PLATFORM="x86-linux"
    RUST_TARGET="x86_64-unknown-linux-gnu"
    EXPECTED_SHA256="89abcab3d7c28414c3f6b8a438e67a5d1f45d4432e67a6f565130be60d76e865"
    ;;
  Linux:aarch64|Linux:arm64)
    PLATFORM="arm64-linux"
    RUST_TARGET="aarch64-unknown-linux-gnu"
    EXPECTED_SHA256="5911851bd2a2083bf4072359f14d06c57f92c31ab17237f6e75506f3d4dfc5ac"
    ;;
  *)
    echo "ERROR: Unsupported platform ${os}/${arch}" >&2
    exit 1
    ;;
esac

ARCHIVE="verus-${VERUS_VERSION}-${PLATFORM}.zip"
URL="https://github.com/verus-lang/verus/releases/download/${VERUS_TAG}/${ARCHIVE}"
VERUS_DIR="${INSTALL_DIR}/verus-${PLATFORM}"
VERUS_BIN="${VERUS_DIR}/verus"

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

if [[ ! -x "$VERUS_BIN" ]]; then
  mkdir -p "$VERUS_CACHE_ROOT"
  stage_dir="${INSTALL_DIR}.tmp.$$"
  rm -rf "$stage_dir"
  mkdir -p "$stage_dir"
  trap 'rm -rf "$stage_dir"' EXIT

  echo "Downloading Verus ${VERUS_VERSION} (${PLATFORM})..."
  curl -fsSL -o "${stage_dir}/${ARCHIVE}" "$URL"
  actual_sha=$(sha256_file "${stage_dir}/${ARCHIVE}")
  if [[ "$actual_sha" != "$EXPECTED_SHA256" ]]; then
    echo "ERROR: SHA256 mismatch for ${ARCHIVE}: expected ${EXPECTED_SHA256}, got ${actual_sha}" >&2
    exit 1
  fi

  unzip -q -o "${stage_dir}/${ARCHIVE}" -d "$stage_dir"
  rm -f "${stage_dir}/${ARCHIVE}"
  if [[ "$os" == "Darwin" && -f "${stage_dir}/verus-${PLATFORM}/macos_allow_gatekeeper.sh" ]]; then
    bash "${stage_dir}/verus-${PLATFORM}/macos_allow_gatekeeper.sh" >/dev/null 2>&1 || true
  fi
  rm -rf "$INSTALL_DIR"
  mv "$stage_dir" "$INSTALL_DIR"
  trap - EXIT
fi

if [[ ! -x "$VERUS_BIN" ]]; then
  found_bin=$(find "$INSTALL_DIR" -maxdepth 3 -type f -name verus -perm -111 | head -n1 || true)
  if [[ -n "$found_bin" && -x "$found_bin" ]]; then
    VERUS_BIN="$found_bin"
  else
    echo "ERROR: Verus binary not found under ${INSTALL_DIR}" >&2
    exit 1
  fi
fi

TOOLCHAIN="${REQUIRED_RUST}-${RUST_TARGET}"
if ! rustup toolchain list | awk '{print $1}' | grep -Fxq "$TOOLCHAIN"; then
  echo "Installing required Rust toolchain ${TOOLCHAIN}..."
  rustup toolchain install "$TOOLCHAIN" --profile minimal
fi

# Guard against admit()/assume() cheating in verified source files (ignoring // comments).
python3 - "$ROOT/crates/lamina_core/src" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
pattern = re.compile(r'\b(admit|assume)\s*\(')
hits = []
for path in sorted(root.rglob('*.rs')):
    for lineno, line in enumerate(path.read_text().splitlines(), 1):
        code = line.split('//', 1)[0]
        if pattern.search(code):
            hits.append(f"{path.relative_to(root.parent.parent)}:{lineno}: {line.strip()}")
if hits:
    print("ERROR: Forbidden admit()/assume() found in lamina_core:", file=sys.stderr)
    for h in hits:
        print(f"  {h}", file=sys.stderr)
    sys.exit(1)
PY

echo "Verifying crates/lamina_core with Verus ${VERUS_VERSION}..."
"$VERUS_BIN" "$ROOT/crates/lamina_core/src/lib.rs" --crate-type=lib --no-cheating "$@"
