# Oracle ARM64 benchmark environment

The user authorized dedicating both existing Oracle OKE worker VMs to testing,
including removing application workloads or Kubernetes if necessary. We retained
Kubernetes and reversibly paused the application workloads. No new VM, block
volume, or public load balancer was created.

Each worker exposes 2 ARM64 CPUs and about 10.6 GiB physical RAM. Kubernetes
allocates 1830m CPU and about 8.45 GiB RAM. Both run Oracle Linux 9.8 with kernel
6.12. The build and benchmark pods have a 2-CPU limit and 8 GiB memory limit.
The initial image resolved to
`postgres@sha256:839fbb5a4942a7758dd93e18b42ea5649807491a0545b5eeeb8f0b8bb11857a5`.

- Builder: namespace `pg-analytics-bench`, pod `builder`, worker `10.0.1.244`.
  `/work` is temporary pod storage on the existing boot disk.
- Benchmark: namespace `kagent`, pod `benchmark`, worker `10.0.1.220`.
  `/work` is **only** subdirectory `pg-analytics-bench-20261101` of the existing
  50 GiB `kagent-postgresql` PVC. The old database files remain untouched.
  The pod uses the PVC's namespace because PVC references are namespace-local.
- Source is copied to `/work/pg-analytics` in each pod.
- Kubeconfig and backups are local ignored files under `.local/cloud/`.

`pause-workloads.py` saved replica counts and DaemonSet selectors before pausing
controllers in `agentgateway-system`, `ate-system`, `kagent`, and
`podcertificate-controller-system`. The backup is mode 0600 at
`.local/cloud/workloads-before-benchmark.json`. The script refuses to overwrite
it. Kubernetes system workloads were retained. Completed privileged maintenance
pods pruned only unused CRI-O images and were then removed; their logs are saved
in `.local/cloud/image-cleanup-*.log`.

The first PVC benchmark pod failed CPU admission because its predecessor was
still terminating. It never ran setup. The replacement uses a node selector
through the scheduler, rather than direct node binding, and reached Ready.

## Build and setup

`bootstrap-builder.sh` installs Rust 1.92.0 and builds the locked extension with
2 jobs. `bootstrap-benchmark.sh` builds TimescaleDB 2.31.0, installs the official
ClickHouse 26.10.2.103 ARM64 release, and downloads official ClickBench partition
zero. Both archives and the dataset are checked against recorded SHA256 values.
The ClickHouse release was resolved from the official GitHub releases API.

Each setup is a background process with PID in `/work/logs/bootstrap.pid`.
Do not launch a second copy just because a local `kubectl` request timed out.
Inspect the actual `/proc/PID/stat` and logs first. Logs:

- Builder: `/work/logs/bootstrap.log`, `/work/logs/cargo-build.log`;
  terminal success marker `/work/logs/build-status.txt`.
- Benchmark: `/work/logs/bootstrap.log`, `timescaledb-configure.log`,
  `timescaledb-build.log`, `timescaledb-install.log`; terminal success marker
  `/work/logs/setup-status.txt`.
- Both: `/work/logs/environment.txt` records actual versions and cgroup limits.

These setup steps are not evidence of successful extension validation or
performance parity. Native Linux tests and comparative measurements must still
run after dependencies and the extension are ready. Full ClickBench also needs
an explicit disk-capacity/load plan; the 50 GiB volume does not fit a 75 GiB heap.

## Restore applications

After stopping/removing the benchmark pod to release its resources, run
`python3 scripts/cloud/pause-workloads.py --restore` from the repository.
This restores saved replica counts and removes the temporary DaemonSet selector.
It does not delete benchmark files or application volumes. Keep the backup until
restoration is verified. Never delete the old PVC or its non-benchmark data as
part of routine benchmark cleanup.
