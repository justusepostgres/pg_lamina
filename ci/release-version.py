#!/usr/bin/env python3
"""Validate a release tag against the extension's base version."""
import re
import sys
import tomllib
from pathlib import Path


def validate(tag, version):
    match = re.fullmatch(r'v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?', tag)
    if not match or '.'.join(match.groups()[:3]) != version:
        raise ValueError(f'Expected v{version} or v{version}-rc.N, received {tag!r}')
    return tag[1:]


if __name__ == '__main__':
    version = tomllib.loads(Path('Cargo.toml').read_text())['package']['version']
    control = Path('pg_lamina.control').read_text()
    if f"default_version = '{version}'" not in control:
        raise SystemExit('Cargo and SQL extension versions differ')
    print(validate(sys.argv[1], version))
