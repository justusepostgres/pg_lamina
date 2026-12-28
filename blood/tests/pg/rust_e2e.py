"""The Rust version's own end-to-end tests against an extension that cluster.sh installed.

rust_e2e.py NAME SUITE [options of the suite], with RUST_DIR and PG_CONFIG as for cluster.sh.
SUITE is e2e_milestones or e2e_bug_hunt, which make clusters of their own, or e2e or e2e_verus,
which use the running one."""
import importlib
import os
import pathlib
import subprocess
import sys

sys.dont_write_bytecode = True
repo = pathlib.Path(__file__).resolve().parents[2]
rust = os.environ.get("RUST_DIR", str(repo / "build/rust"))
name, suite = sys.argv.pop(1), sys.argv.pop(1)
installed = repo / "build/pg" / name
binaries = subprocess.run([os.environ.get("PG_CONFIG", "pg_config"), "--bindir"], capture_output=True, text=True, check=True).stdout.strip()
# PostgreSQL 17 cannot be told where to look; there the extension is in its own directories.
paths = {"extension_control_path": f"{installed}/share:$system", "dynamic_library_path": f"{installed}/lib:$libdir"} if (installed / "lib").exists() else {}
sys.path.insert(0, rust)
os.chdir(rust)


def milestones():
    harness = importlib.import_module("tests.e2e_milestones.harness")
    original = harness.EphemeralCluster.__init__

    def init(self, *args, **options):
        original(self, *args, **options)
        self.extra_conf = [*self.extra_conf, *(f"{k} = '{v}'" for k, v in paths.items())]

    harness.EphemeralCluster.__init__ = init
    return importlib.import_module("tests.e2e_milestones.runner").main


def bug_hunt():
    cluster = importlib.import_module("tests.e2e_bug_hunt.cluster")
    original = cluster.EphemeralCluster._run_pg_bin

    def run(self, tool, args, **options):
        if tool == "pg_ctl" and args[-1] == "start":
            args = [*args[:-1], "-o", " ".join(f"-c '{k}={v}'" for k, v in paths.items()), "start"]
        return original(self, tool, args, **options)

    cluster.EphemeralCluster._run_pg_bin = run
    sys.argv += ["--pg-bin", binaries]
    return importlib.import_module("tests.e2e_bug_hunt.run_e2e").main


def running():
    client = importlib.import_module(f"tests.{suite}.pg_client")
    original = getattr(client, "pg_ctl", None)

    def pg_ctl(cfg, action, *, data_dir=None, **options):
        conf = pathlib.Path(data_dir or "/nowhere") / "postgresql.conf"
        if action == "start" and conf.exists() and str(installed) not in conf.read_text():
            with conf.open("a") as f:
                f.writelines(f"{k} = '{v}'\n" for k, v in paths.items())
        return original(cfg, action, data_dir=data_dir, **options)

    socket = subprocess.run([repo / "tests/pg/cluster.sh", "socket", name], capture_output=True, text=True, check=True).stdout.strip()
    sys.argv += ["--pg-bin", binaries, "--host", socket, "--port", "55451" if name == "rust" else "55450", "--user", "postgres"]
    runner = importlib.import_module(f"tests.{suite}.run_{suite}")
    for loaded, module in list(sys.modules.items()):
        if loaded.startswith(f"tests.{suite}.") and hasattr(module, "pg_ctl"):
            module.pg_ctl = pg_ctl
    return runner.main


sys.exit({"e2e_milestones": milestones, "e2e_bug_hunt": bug_hunt}.get(suite, running)()())
