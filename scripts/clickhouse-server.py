#!/usr/bin/env python3
"""Run the local benchmark server in the foreground; preserve existing data."""
import os
import subprocess
import sys
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent.parent
LOCAL = ROOT / '.local'


def main():
    LOCAL.mkdir(exist_ok=True)
    root = ET.Element('clickhouse')

    def add(path, value):
        node = root
        for name in path.split('/'):
            child = node.find(name)
            node = child if child is not None else ET.SubElement(node, name)
        node.text = str(value)

    for path, value in {
        'logger/level': 'warning',
        'logger/log': LOCAL / 'clickhouse-server.log',
        'logger/errorlog': LOCAL / 'clickhouse-server.err.log',
        'listen_host': '127.0.0.1', 'http_port': 18123,
        'path': str(LOCAL / 'clickhouse-bench') + '/',
        'tmp_path': str(LOCAL / 'clickhouse-bench/tmp') + '/',
        'user_files_path': str(LOCAL) + '/',
        'max_server_memory_usage': 2147483648,
        'mark_cache_size': 67108864, 'uncompressed_cache_size': 0,
        'background_schedule_pool_size': 4,
        'profiles/default/max_threads': 4,
        'profiles/default/max_memory_usage': 268435456,
        'profiles/default/use_query_cache': 0,
        'users/default/password': '',
        'users/default/networks/ip': '127.0.0.1',
        'users/default/profile': 'default', 'users/default/quota': 'default',
        'quotas/default/interval/duration': 3600,
        **{f'quotas/default/interval/{key}': 0 for key in
           ('queries', 'errors', 'result_rows', 'read_rows', 'execution_time')},
    }.items():
        add(path, value)
    config = LOCAL / 'clickhouse-config.xml'
    ET.ElementTree(root).write(config, encoding='unicode')
    binary = str(LOCAL / 'bin/clickhouse')
    if sys.platform == 'darwin':
        subprocess.run(['taskpolicy', '-B', '-p', str(os.getpid())], check=True)
    os.execv(binary, [binary, 'server', f'--config-file={config}',
                      f'--pid-file={LOCAL / "clickhouse-server.pid"}'])


if __name__ == '__main__':
    main()
