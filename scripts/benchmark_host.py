"""Lightweight host observations outside measured query intervals."""
import os
import platform
import subprocess
import time
from pathlib import Path


def linux_memory_observation(engine_pids, proc_root=Path('/proc'), cgroup_root=Path('/sys/fs/cgroup')):
    """Best-effort resident memory, not query allocations or an engine RSS cap."""
    result = {'engine_process_memory': [], 'memory_observation_note':
              'RSS includes shared pages; do not sum process RSS as unique usage. '
              'Cgroup counters describe the visible cgroup root and are cumulative.'}
    for pid, engine in engine_pids:
        try:
            fields = dict(line.split(':', 1) for line in (proc_root/str(pid)/'status').read_text().splitlines()
                          if ':' in line)
            memory = {'pid': pid, 'engine': engine}
            for name in ('VmRSS', 'RssAnon', 'RssFile', 'RssShmem'):
                value = fields.get(name, '').split()
                if len(value) == 2 and value[1] == 'kB':
                    memory[name+'_bytes'] = int(value[0]) * 1024
            result['engine_process_memory'].append(memory)
        except (OSError, ValueError):
            # Processes can finish between ps and procfs reads.
            continue
    cgroup = {}
    for name in ('memory.current', 'memory.max', 'memory.events', 'memory.stat'):
        try:
            raw = (cgroup_root/name).read_text().strip()
            if name in ('memory.current', 'memory.max'):
                value = raw if raw == 'max' else int(raw)
            else:
                value = {key: int(count) for key, count in
                         (line.split() for line in raw.splitlines())}
            cgroup[name] = value
        except (OSError, ValueError):
            continue
    if cgroup:
        result['visible_cgroup_memory'] = cgroup
    # These are cumulative cgroup observations, not per-engine attribution.
    # Compare snapshots around an interval; never interpret totals as query I/O.
    activity = {}
    for name in ('io.stat', 'io.pressure', 'memory.pressure', 'cpu.pressure'):
        try:
            rows = {}
            for line in (cgroup_root/name).read_text().splitlines():
                key, *fields = line.split()
                values = {}
                for field in fields:
                    metric, raw = field.split('=', 1)
                    values[metric] = float(raw) if metric.startswith('avg') else int(raw)
                rows[key] = values
            activity[name] = rows
        except (OSError, ValueError):
            continue
    if activity:
        result['visible_cgroup_activity'] = activity
    return result


def snapshot():
    result = dict(unix_seconds=time.time(), logical_cpus=os.cpu_count(),
                  load_average=list(os.getloadavg()), platform=platform.platform())
    try:
        output = subprocess.check_output(['ps', '-axo', 'pid=,pcpu=,rss=,comm='], text=True, timeout=10)
        cpu = rss = largest = 0.0
        engines = []
        for line in output.splitlines():
            fields = line.split(None, 3)
            if len(fields) != 4:
                continue
            pid, percent, kib, command = fields
            # Keep application names/arguments out of the persisted report.
            name = command.rsplit('/', 1)[-1]
            if name.startswith('postgres') or name.startswith('clickhouse'):
                engines.append((int(pid), 'postgres' if name.startswith('postgres') else 'clickhouse'))
                continue
            percent = float(percent)
            cpu += percent
            rss += int(kib) * 1024
            largest = max(largest, percent)
        result.update(non_engine_cpu_percent=cpu, non_engine_rss_bytes=int(rss),
                      largest_non_engine_cpu_percent=largest)
        if platform.system() == 'Linux':
            result.update(linux_memory_observation(engines))
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        result['observation_error'] = str(error)
    return result


def normal_driver_scheduling():
    if platform.system() == 'Darwin':
        subprocess.run(['taskpolicy', '-B', '-p', str(os.getpid())], check=True)


def process_scheduling(pid):
    output = subprocess.check_output(['ps','-p',str(pid),'-o','pri=,nice=,stat='], text=True, timeout=10)
    priority, nice, state = output.split()
    return dict(pid=int(pid), priority=int(priority), nice=int(nice), state=state)
