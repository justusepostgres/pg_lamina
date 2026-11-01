"""Lightweight host observations outside measured query intervals."""
import os
import platform
import subprocess
import time


def snapshot():
    result = dict(unix_seconds=time.time(), logical_cpus=os.cpu_count(),
                  load_average=list(os.getloadavg()), platform=platform.platform())
    try:
        output = subprocess.check_output(['ps', '-axo', 'pcpu=,rss=,comm='], text=True, timeout=10)
        cpu = rss = largest = 0.0
        for line in output.splitlines():
            fields = line.split(None, 2)
            if len(fields) != 3:
                continue
            percent, kib, command = fields
            # Keep application names/arguments out of the persisted report.
            name = command.rsplit('/', 1)[-1]
            if name.startswith('postgres') or name.startswith('clickhouse'):
                continue
            percent = float(percent)
            cpu += percent
            rss += int(kib) * 1024
            largest = max(largest, percent)
        result.update(non_engine_cpu_percent=cpu, non_engine_rss_bytes=int(rss),
                      largest_non_engine_cpu_percent=largest)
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
