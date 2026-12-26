"""Damages files at random and checks that the tools refuse them or read on, but never trap, crash or hang.
usage: damage.py parquet INGEST_BINARY SEED COUNT FILE...
       damage.py part QUERY_BINARY SEED COUNT TABLE=QUERIES PART_DIR..."""
import concurrent.futures, json, os, queue, random, re, shutil, struct, subprocess, sys, tempfile
from compression import zstd

kind, tool, seed, count, sources = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5:]
if kind == "part": table, queries = sources.pop(0).split("=")
# Half of the machine, politely: each run gets two processors and starts only as many threads.
os.nice(15)
cores = sorted(os.sched_getaffinity(0))
pairs = queue.SimpleQueue()
for i in range(max(1, len(cores) // 4)): pairs.put(cores[i * 2:i * 2 + 2])
work = tempfile.mkdtemp(prefix="damage", dir=os.path.dirname(os.path.abspath(tool)))
# Numbers at the edges of what the formats can hold, as they are and as variable-length ones.
EDGES = [struct.pack("<Q", x)[:n] for x in (0, 1, 0x7F, 0xFFFF, 0x7FFFFFFF, 0x80000000, 0xFFFFFFFF, 1 << 40, (1 << 63) - 1, 1 << 63, (1 << 64) - 1) for n in (1, 2, 4, 8)]
EDGES += [b"0", b"-1", b"4294967296", b"9223372036854775807", b"18446744073709551615"]
EDGES += [b"\xff" * n + b"\x01" for n in (1, 2, 3, 4, 5, 8, 9)] + [b"\xfe" + b"\xff" * n + b"\x01" for n in (1, 3, 4, 7, 8)] + [b"\x80" * 9 + b"\x01"]


def damage(d, r, may_grow):
    d = bytearray(d)
    for _ in range(r.choice((1, 1, 1, 2, 4))):
        if not d: break
        at, how = r.randrange(len(d)), r.randrange(5)
        if how == 0: d[at] ^= 1 << r.randrange(8)
        elif how == 1: d[at] = r.randrange(256)
        elif how == 2:
            e = r.choice(EDGES); d[at:at + (0 if may_grow and r.random() < 0.7 else len(e))] = e
        elif how == 3: at2 = r.randrange(len(d)); n = r.randrange(1, 9); d[at:at + n] = d[at2:at2 + n]
        elif may_grow: del d[at:at + r.randrange(1, 9)]
    return bytes(d)


def thrift(d, at):
    """The struct at `at` as {id: value}, and where it ends."""
    def varint():
        nonlocal at
        v = shift = 0
        while True:
            b = d[at]; at += 1; v |= (b & 127) << shift; shift += 7
            if b < 128: return v

    def value(ty):
        nonlocal at
        if ty in (1, 2): return ty == 1
        if ty == 3: at += 1; return d[at - 1]
        if ty < 7: v = varint(); return v >> 1 ^ -(v & 1)
        if ty == 7: at += 8; return None
        if ty == 8: n = varint(); at += n; return d[at - n:at]
        if ty in (9, 10):
            b = d[at]; at += 1; n = b >> 4 if b >> 4 != 15 else varint()
            return [value(3 if b & 15 < 3 else b & 15) for _ in range(n)]
        out, id = {}, 0
        while True:
            b = d[at]; at += 1
            if b & 15 == 0: return out
            if b >> 4: id += b >> 4
            else: v = varint(); id = v >> 1 ^ -(v & 1)
            out[id] = value(b & 15)

    v = value(12)
    return v, at


def pages(source, seen={}):
    """Where the headers of all pages begin and end, and where their contents do."""
    if source not in seen:
        d = open(source, "rb").read()
        out = []
        for g in thrift(d, len(d) - 8 - struct.unpack("<I", d[-8:-4])[0])[0][4]:
            for c in g[1]:
                m = c[3]; at = min(x for x in (m[9], m.get(11)) if x); end = at + m[7]
                while at < end: h, body = thrift(d, at); out.append((at, body, body + h[3])); at = body + h[3]
        seen[source] = out
    return seen[source]


def damaged_parquet(source, to, r):
    d = open(source, "rb").read()
    n = struct.unpack("<I", d[-8:-4])[0]
    body, footer = d[:-8 - n], d[-8 - n:-8]
    if r.random() < 0.4: footer = damage(footer, r, True)
    else:
        # Of the contents the start is the interesting part. What follows must stay where it is.
        at, middle, end = r.choice(pages(source))
        old = body[at:end]; cut = middle - at + r.choice((0, 0, 16))
        new = damage(old[:cut], r, True) + old[cut:]
        body = body[:at] + new[:len(old)].ljust(len(old), b"\0") + body[end:]
    open(to, "wb").write(body + footer + struct.pack("<I", len(footer)) + b"PAR1")


def damaged_part(source, to, r):
    shutil.copytree(source, to)
    how = r.random()
    if how < 0.25: return damage_meta(to, r)
    if how < 0.65: return damage_block(to, r)
    f = os.path.join(to, r.choice(sorted(os.listdir(to))))
    d = open(f, "rb").read()
    d = d[:r.randrange(len(d) + 1)] if r.random() < 0.1 else damage(d, r, r.random() < 0.3)
    open(f, "wb").write(d)


def damage_meta(to, r):
    """Another number or word somewhere in the JSON."""
    d = open(to + "/part.meta", "rb").read()[8:].decode()
    words = list(re.finditer(r'(?<=:)\d+|(?<=[\[,])\d+|true|false|(?<=:")\w+', d))
    w = r.choice(words)
    if w[0] in ("true", "false"): new = "false" if w[0] == "true" else "true"
    elif w[0].isdigit(): new = r.choice(("0", "1", "8191", "30001", "65536", "4294967295", "9223372036854775807", "18446744073709551615", str(int(w[0]) + 1)))
    else: new = r.choice([x[0] for x in words if x[0][0].isupper()])
    d = (d[:w.start()] + new + d[w.end():]).encode()
    open(to + "/part.meta", "wb").write(b"LMN2" + struct.pack("<I", len(d)) + d)


def damage_block(to, r):
    """Damage inside a compressed block, which is compressed again and put at the end of its file."""
    columns = json.loads(open(to + "/part.meta", "rb").read()[8:])["columns"]
    bundle = bytearray(open(to + "/part.bundle", "rb").read())
    marks = {}
    for i in range(struct.unpack_from("<I", bundle, 4)[0]):
        what, col, off, n = struct.unpack_from("<BIQQ", bundle, 8 + i * 21)
        if what == 2 and columns[col]["codec"] == "Zstd" or what == 3: marks[what, col] = off, n
    what, col = r.choice(sorted(marks)); off, n = marks[what, col]
    f = f"{to}/col_{col}.{'bin' if what == 2 else 'lbin'}"
    d = open(f, "rb").read()
    block, packed = struct.unpack_from("<QI", bundle, off + r.randrange(n // 24) * 24)
    raw = zstd.decompress(d[block:block + packed])
    # The start of a granule says how to read the rest.
    starts = [struct.unpack_from("<I", bundle, at + 16)[0] for at in range(off, off + n, 24) if struct.unpack_from("<Q", bundle, at)[0] == block]
    at = r.choice(starts) if r.random() < 0.6 else r.randrange(len(raw))
    end = min(len(raw), at + r.choice((1, 24, 4096)))
    new = (raw[:at] + damage(raw[at:end], r, True) + raw[end:])[:len(raw)].ljust(len(raw), b"\xff")
    new_packed = zstd.compress(new)
    open(f, "ab").write(new_packed)
    for at in range(off, off + n, 24):
        if struct.unpack_from("<Q", bundle, at)[0] == block: struct.pack_into("<QI", bundle, at, len(d), len(new_packed))
    open(to + "/part.bundle", "wb").write(bundle)


def one(i):
    r = random.Random(seed * 1_000_003 + i)
    source, at = r.choice(sources), f"{work}/{i}"
    os.mkdir(at)
    if kind == "parquet":
        damaged_parquet(source, at + "/x.parquet", r); os.mkdir(at + "/out")
        command = [tool, at + "/x.parquet", at + "/out"]
    else:
        damaged_part(source, at + "/part", r)
        command = [tool, f"{table}={at}/part", queries]
    pair = pairs.get()
    try:
        p = subprocess.run(["taskset", "-c", ",".join(map(str, pair))] + command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=60, env={"LAMINA_CACHE_MB": "64"})
        said = p.stderr.decode(errors="replace")
        bad = "trap" if "blood trap" in said else f"exit {p.returncode}" if p.returncode not in (0, 1) else ""
    except subprocess.TimeoutExpired: bad, said = "hangs", ""
    finally: pairs.put(pair)
    if not bad: shutil.rmtree(at); return p.returncode, None
    return 2, f"{bad}: {next((l for l in said.splitlines() if 'trap' in l), said[:200])}  [{at}]"


with concurrent.futures.ThreadPoolExecutor(pairs.qsize()) as pool: done = list(pool.map(one, range(count)))
wrong = {}
for _, what in done:
    if what: wrong.setdefault(what.split("  [")[0], []).append(what)
for k, v in sorted(wrong.items(), key=lambda x: -len(x[1])): print(f"{len(v)} times {v[0]}")
print(f"{kind}: {count} damaged, {sum(c == 0 for c, _ in done)} read, {sum(c == 1 for c, _ in done)} refused, {sum(c == 2 for c, _ in done)} failed")
if not wrong: shutil.rmtree(work)
sys.exit(1 if wrong else 0)
