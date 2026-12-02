#!/usr/bin/env bash
set -Eeuo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

PG_MAJOR=${PG_MAJOR:-17}
case "$PG_MAJOR" in
  17|18|19) ;;
  *) echo "ERROR: Unsupported PG_MAJOR=$PG_MAJOR (expected 17, 18, or 19)" >&2; exit 1 ;;
esac

if [[ -n "${RELEASE_TAG:-}" ]]; then
  VERSION=$(python3 ci/release-version.py "$RELEASE_TAG")
elif [[ -n "${VERSION:-}" ]]; then
  VERSION="${VERSION#v}"
else
  VERSION=$(python3 -c "import tomllib; from pathlib import Path; print(tomllib.loads(Path('Cargo.toml').read_text())['package']['version'])")
fi

ARCH=${ARCH:-$(dpkg --print-architecture)}
BUILD_TARGET=${CARGO_TARGET_DIR:-$ROOT/target}
LIB_PATH="$BUILD_TARGET/release/libpg_lamina.so"

if [[ ! -f "$LIB_PATH" ]]; then
  cargo build --release --locked --no-default-features --features "pg${PG_MAJOR}"
fi
[[ -f "$LIB_PATH" ]] || { echo "Missing compiled library: $LIB_PATH" >&2; exit 1; }
[[ -f "$ROOT/LICENSE" ]] || { echo "Missing LICENSE file" >&2; exit 1; }
[[ -f "$ROOT/pg_lamina.control" ]] || { echo "Missing pg_lamina.control" >&2; exit 1; }

echo "Checking shared library dependencies for $LIB_PATH..."
ldd_output=$(ldd "$LIB_PATH")
printf '%s\n' "$ldd_output"
if grep -q 'not found' <<<"$ldd_output"; then
  echo "ERROR: Missing shared library dependencies in $LIB_PATH" >&2
  exit 1
fi

pkg_name="pg_lamina-v${VERSION}-pg${PG_MAJOR}-ubuntu24.04-${ARCH}"
tarball="${pkg_name}.tar.gz"
out_dir="$ROOT/release-artifacts"
stage_parent="$out_dir/.stage-pg${PG_MAJOR}-${ARCH}"
pkg_dir="$stage_parent/$pkg_name"

rm -rf "$stage_parent"
mkdir -p "$pkg_dir/lib" "$pkg_dir/share/extension" "$out_dir"

install -m 644 "$ROOT/LICENSE" "$pkg_dir/LICENSE"
install -m 755 "$LIB_PATH" "$pkg_dir/lib/pg_lamina.so"
install -m 644 "$ROOT/pg_lamina.control" "$pkg_dir/share/extension/pg_lamina.control"

shopt -s nullglob
sql_files=("$ROOT"/sql/pg_lamina--*.sql)
shopt -u nullglob
if [[ ${#sql_files[@]} -lt 3 ]]; then
  echo "ERROR: Expected at least 3 SQL extension files, found ${#sql_files[@]}" >&2
  exit 1
fi
for sql in "${sql_files[@]}"; do
  install -m 644 "$sql" "$pkg_dir/share/extension/$(basename "$sql")"
done

cat > "$pkg_dir/install.sh" <<INSTALL_SH
#!/usr/bin/env bash
set -euo pipefail

TARGET_PG_MAJOR=${PG_MAJOR}
PKG_ROOT=\$(cd "\$(dirname "\$0")" && pwd)

PG_CONFIG=""
if [[ -n "\${PGRX_PG_CONFIG_PATH:-}" ]]; then
  PG_CONFIG="\$PGRX_PG_CONFIG_PATH"
elif [[ -x "/usr/lib/postgresql/\${TARGET_PG_MAJOR}/bin/pg_config" ]]; then
  PG_CONFIG="/usr/lib/postgresql/\${TARGET_PG_MAJOR}/bin/pg_config"
elif [[ -x "/opt/homebrew/opt/postgresql@\${TARGET_PG_MAJOR}/bin/pg_config" ]]; then
  PG_CONFIG="/opt/homebrew/opt/postgresql@\${TARGET_PG_MAJOR}/bin/pg_config"
elif command -v pg_config >/dev/null 2>&1; then
  PG_CONFIG=\$(command -v pg_config)
fi

if [[ -n "\$PG_CONFIG" ]]; then
  pg_ver=\$("\$PG_CONFIG" --version)
  if [[ "\$pg_ver" != "PostgreSQL \${TARGET_PG_MAJOR}"* ]]; then
    echo "ERROR: Package targets PostgreSQL \${TARGET_PG_MAJOR}, but \$PG_CONFIG reported '\$pg_ver'. Set PGRX_PG_CONFIG_PATH." >&2
    exit 1
  fi
  PKGLIBDIR=\$("\$PG_CONFIG" --pkglibdir)
  SHAREDIR=\$("\$PG_CONFIG" --sharedir)
elif [[ -x "/usr/lib/postgresql/\${TARGET_PG_MAJOR}/bin/postgres" && -d "/usr/lib/postgresql/\${TARGET_PG_MAJOR}/lib" && -d "/usr/share/postgresql/\${TARGET_PG_MAJOR}" ]]; then
  PKGLIBDIR="/usr/lib/postgresql/\${TARGET_PG_MAJOR}/lib"
  SHAREDIR="/usr/share/postgresql/\${TARGET_PG_MAJOR}"
else
  echo "ERROR: pg_config not found and default PostgreSQL \${TARGET_PG_MAJOR} directories do not exist. Set PGRX_PG_CONFIG_PATH." >&2
  exit 1
fi
[[ "\$PKGLIBDIR" == /* && "\$PKGLIBDIR" != / && "\$SHAREDIR" == /* && "\$SHAREDIR" != / ]]

install -d -m 755 "\$PKGLIBDIR" "\$SHAREDIR/extension"
install -m 755 "\$PKG_ROOT/lib/pg_lamina.so" "\$PKGLIBDIR/pg_lamina.so"
install -m 644 "\$PKG_ROOT/share/extension/pg_lamina.control" "\$SHAREDIR/extension/pg_lamina.control"
for sql in "\$PKG_ROOT"/share/extension/pg_lamina--*.sql; do
  install -m 644 "\$sql" "\$SHAREDIR/extension/\$(basename "\$sql")"
done
INSTALL_SH
chmod 755 "$pkg_dir/install.sh"

tar -C "$stage_parent" -czf "$out_dir/$tarball" "$pkg_name"
rm -rf "$stage_parent"

(
  cd "$out_dir"
  sha256sum "$tarball" > "${tarball}.sha256"
)

echo "Packaged $out_dir/$tarball"
tar -tzf "$out_dir/$tarball"
