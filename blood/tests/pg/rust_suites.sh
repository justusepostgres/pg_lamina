#!/bin/bash
# Run end-to-end suites of the Rust version against both versions, whose clusters must be running with
# `-c shared_preload_libraries=pg_lamina -c lamina.sql_dialect=postgres`, and list the tests that only the Rust version passes.
# The suite e2e is about version 0.3; most of it fails for both.
#   rust_suites.sh [SUITE...]
cd "$(dirname "$0")/../.."
mkdir -p build/suites
for s in ${*:-e2e_verus e2e_bug_hunt}; do
  for n in rust blood; do python3 tests/pg/rust_e2e.py $n "$s" > "build/suites/$s.$n.txt" 2>&1; done
  python3 - "$s" <<'P'
import re, sys
found = {}
for n in ("rust", "blood"):
    text = open(f"build/suites/{sys.argv[1]}.{n}.txt", errors="replace").read()
    # Both `[ 12/183] PASS T1 name` and `[PASS] ID name`, with the reason on the lines below.
    for m in re.finditer(r"^\[(?: *\d+/\d+\] )?(PASS|FAIL)\b(.*(?:\n(?!\[ *(?:\d+/|PASS|FAIL|SKIP)).*)*)", text, re.M):
        name = re.search(r"[A-Za-z]\w*_\w+", m[2])
        if name: found.setdefault(name[0], {})[n] = (m[1], m[2])
passed = {n: sum(v.get(n, "-")[0] == "PASS" for v in found.values()) for n in ("rust", "blood")}
print(f"== {sys.argv[1]}: {len(found)} tests, Rust passes {passed['rust']}, Blood {passed['blood']}")
for k, v in found.items():
    if v.get("rust", "-")[0] == "PASS" and v.get("blood", "-")[0] != "PASS":
        why = [l for l in v.get("blood", ("", "did not run"))[1].split("\n") if re.search("error|expected|assert", l, re.I)]
        print(f"  only Rust passes {k}: {' / '.join(why[-2:])[:300]}")
P
done
