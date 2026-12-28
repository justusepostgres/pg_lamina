"""Checks a running server. usage: check.py SERVE_BINARY TABLES QUERIES EXPECTED DIALECT
TABLES is NAME=DIR[,DIR...][;...]; EXPECTED is what the `query` tool wrote for QUERIES."""
import json, math, os, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time

serve, spec, queries, expected, dialect = sys.argv[1:]
tables = [{"table_name": n, "part_dirs": d.split(",")} for n, d in (t.split("=") for t in spec.split(";"))]
work = tempfile.mkdtemp()
path = work + "/engine.sock"
server = subprocess.Popen([serve, path])
for _ in range(100):
    if os.path.exists(path): break
    time.sleep(0.05)
assert os.stat(path).st_mode & 0o777 == 0o600, "socket mode"


class Client:
    def __init__(self):
        self.s = socket.socket(socket.AF_UNIX)
        self.s.settimeout(60)
        self.s.connect(path)

    def exactly(self, n):
        out = b""
        while len(out) < n:
            b = self.s.recv(n - len(out))
            if not b: raise EOFError
            out += b
        return out

    def raw(self, body):
        self.s.sendall(struct.pack("<I", len(body)) + body)
        return json.loads(self.exactly(struct.unpack("<I", self.exactly(4))[0]))

    def ask(self, sql, **more):
        return self.raw(json.dumps({"sql": sql, "tables": tables, "workers": 12, "dialect": dialect, **more}).encode())


def same(a, b):
    """Sums of floats differ in the last digits with the order in which workers finish."""
    if type(a) is float and type(b) is float: return math.isclose(a, b, rel_tol=1e-9)
    return type(a) is type(b) and a == b


c = Client()
wrong = 0
sqls = [l for l in open(queries).read().split("\n") if l.strip()]
wants = [l.split("\t", 2)[2] for l in open(expected).read().split("\n") if l]
assert len(sqls) == len(wants)
for sql, want in zip(sqls, wants):
    got = c.ask(sql)
    if want.startswith("error: "):
        ok = got == {"Err": want[7:]}
    else:
        rows = json.loads(want)
        ok = "OkWithStats" in got and len(got["OkWithStats"]["rows"]) == len(rows)
        if ok:
            # Objects have no order and drop repeated names, so compare the values they do have.
            for g, w in zip(got["OkWithStats"]["rows"], rows):
                ok = ok and all(any(same(v, x) for x in w) for v in g.values())
    if not ok and "now()" not in sql:
        wrong += 1
        print("differs:", sql, str(got)[:200], want[:200])
print(f"{len(sqls) - wrong} of {len(sqls)} answers agree")

first = tables[0]["table_name"]
count = f"SELECT count(*) AS n FROM {first}"
assert "Explain" in c.ask(count, explain_only=True)
assert c.raw(b"nonsense")["Err"].startswith("decode worker request")
assert c.raw(json.dumps({"sql": count, "workers": 1, "tables": [{"table_name": first, "part_dirs": []}]}).encode()) == "Fallback"
assert "/none/part.meta" in c.raw(json.dumps({"sql": count, "workers": 1, "table_name": first, "part_dirs": ["/none"]}).encode())["Err"]
assert "memory budget exceeded" in c.ask(f"SELECT * FROM {first} ORDER BY 1", generic_max_memory_mb=1)["Err"]
stats = c.ask(count, tables=[{**tables[0], "pruned_parts": 3, "pruned_granules": 7}])["OkWithStats"]["stats"]
plain = c.ask(count, tables=[tables[0]])["OkWithStats"]["stats"]
assert stats["parts_total"] == plain["parts_total"] + 3 and stats["granules_pruned"] == plain["granules_pruned"] + 7

# A part that is replaced is opened again; one that is gone is an error.
moved = work + "/part"
shutil.copytree(tables[0]["part_dirs"][0], moved)
one = [{"table_name": first, "part_dirs": [moved]}]
before = c.ask(count, tables=one)["OkWithStats"]["rows"]
shutil.rmtree(moved)
shutil.copytree(tables[-1]["part_dirs"][0], moved)
assert c.ask(count, tables=one)["OkWithStats"]["rows"] != before, "stale part"
assert c.raw(json.dumps({"evict_prefixes": [work]}).encode()) == {"Ok": []}
shutil.rmtree(moved)
time.sleep(4)
fds = [os.readlink(f"/proc/{server.pid}/fd/{f}") for f in os.listdir(f"/proc/{server.pid}/fd")]
assert not any(moved in f for f in fds), "deleted part still open"
assert "Err" in c.ask(count, tables=one)

# Many backends at once, most of them idle. Those over the limit are turned away.
clients = [Client() for _ in range(80)]
served, away = [], []
def use(k):
    try:
        for _ in range(3): assert "OkWithStats" in k.ask(count)
        served.append(k)
    except (EOFError, ConnectionError, BrokenPipeError): away.append(k)
threads = [threading.Thread(target=use, args=(k,)) for k in clients]
t = time.time()
for x in threads: x.start()
for x in threads: x.join()
print(f"80 more clients: {len(served)} served, {len(away)} turned away, {time.time() - t:.2f} s")
assert len(served) == 63 and len(away) == 17
for k in clients: k.s.close()
time.sleep(0.5)
again = Client()
assert "OkWithStats" in again.ask(count), "slots are not freed"
bad = Client()
bad.s.sendall(struct.pack("<I", 1 << 30))
try: bad.exactly(1); assert False
except EOFError: pass
cut = Client()
cut.s.sendall(b"\x05\x00")
cut.s.close()
t = time.perf_counter()
for _ in range(1000): c.ask(count)
print(f"round trip {(time.perf_counter() - t) * 1000:.0f} us")
server.send_signal(signal.SIGTERM)
assert server.wait(10) == 0, "exit status"
assert not os.path.exists(path), "socket left behind"
print("server ok" if not wrong else "FAILED")
sys.exit(1 if wrong else 0)
