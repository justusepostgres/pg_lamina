#!/usr/bin/env python3
"""Test the batch-local regex reuse with production Cargo artifacts, without linking PG."""
import json
import os
from pathlib import Path
import subprocess
from benchmark_host import normal_driver_scheduling

normal_driver_scheduling()

ROOT = Path(__file__).resolve().parents[1]
env = os.environ.copy()
env.setdefault('PGRX_PG_CONFIG_PATH', '/opt/homebrew/opt/postgresql@17/bin/pg_config')
env.setdefault('LIBCLANG_PATH', '/Library/Developer/CommandLineTools/usr/lib')
result = subprocess.run(['cargo', 'build', '--lib', '--release', '--locked', '-j', '4',
                         '--message-format=json'], cwd=ROOT, env=env,
                        stdout=subprocess.PIPE, text=True, check=True)
metadata = json.loads(subprocess.check_output(
    ['cargo', 'metadata', '--locked', '--offline', '--format-version', '1'],
    cwd=ROOT, env=env, text=True))
package = next(node for node in metadata['resolve']['nodes']
               if node['id'] == metadata['resolve']['root'])
names = {'datafusion', 'regex', 'regex_syntax', 'memchr', 'hashbrown', 'ahash'}
selected = {dep['pkg'] for dep in package['deps'] if dep['name'] in names}
artifacts = {}
for line in result.stdout.splitlines():
    message = json.loads(line)
    if (message['reason'] == 'compiler-artifact'
            and message['package_id'] in selected
            and 'lib' in message['target']['kind']):
        artifacts[message['target']['name']] = next(
            path for path in message['filenames'] if path.endswith('.rlib'))
assert set(artifacts) == names, artifacts
binary = ROOT/'.local/regex-reuse-tests'
binary.parent.mkdir(exist_ok=True)
command = ['rustc', '--edition=2021', '--test', 'src/regex_reuse.rs',
           '-L', 'dependency='+str(Path(artifacts['datafusion']).parent), '-o', str(binary)]
for name, path in artifacts.items():
    command.extend(['--extern', name+'='+path])
subprocess.run(command, cwd=ROOT, check=True)
subprocess.run([str(binary)], cwd=ROOT, check=True)
