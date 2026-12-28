"""Compare two result files: parity.py QUERIES RUST BLOOD"""
import json, struct, sys

def single(v):
    """The digits of a float32. Where two forms are equally short and close, the versions take different ones."""
    if v == 0 or abs(v) > 3e38: return None
    f = struct.unpack("f", struct.pack("f", v))[0]
    n = next(n for n in range(1, 10) if struct.unpack("f", struct.pack("f", float("%.*g" % (n, f))))[0] == f)
    return "%.*g" % (n, f) if float("%.*g" % (n, v)) == v else None

def norm(v):
    if isinstance(v, bool): return str(v)
    if isinstance(v, float) and v != int(v) and single(v): return single(v)
    if isinstance(v, (int, float)):
        if abs(v) < 1e15 and v == int(v): return str(int(v))
        return "%.15g" % v if abs(v) >= 1e15 else "%.9g" % v
    return str(v)

def rows(text, ordered):
    if not text.startswith("["): return ("error", text)
    out = [tuple(sorted(norm(v) for v in (r.values() if isinstance(r, dict) else r))) for r in json.loads(text)]
    return out if ordered else sorted(out)

def load(path):
    out = []
    for line in open(path, errors="replace"):
        n, us, text = line.rstrip("\n").split("\t", 2)
        out.append((int(us), text))
    return out

queries = [l for l in open(sys.argv[1]).read().split("\n") if l.strip()]
rust, blood = load(sys.argv[2]), load(sys.argv[3])
good = 0
for q, (_, r), (_, b) in zip(queries, rust, blood):
    o = "ORDER BY" in q.split(" FROM ")[-1]
    x, y = rows(r, o), rows(b, o)
    if x == y or (x[:1] == ("error",) and y[:1] == ("error",)): good += 1; continue
    print("DIFF", q)
    if isinstance(x, list) and isinstance(y, list):
        for i in range(max(len(x), len(y))):
            if i >= len(x) or i >= len(y) or x[i] != y[i]:
                print("  row", i, "of", len(x), len(y), "rust", str(x[i] if i < len(x) else None)[:200], "| blood", str(y[i] if i < len(y) else None)[:200]); break
    else: print("  rust ", r[:220]); print("  blood", b[:220])
print(f"{good} of {len(queries)} agree")
