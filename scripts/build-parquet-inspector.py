#!/usr/bin/env python3
"""Compile the inspector using the exact dependencies in the production lockfile."""
import json
import os
from pathlib import Path
import subprocess
from benchmark_host import normal_driver_scheduling

normal_driver_scheduling()

ROOT = Path(__file__).resolve().parents[1]
env = os.environ.copy()
env.setdefault('PGRX_PG_CONFIG_PATH','/opt/homebrew/opt/postgresql@17/bin/pg_config')
env.setdefault('LIBCLANG_PATH','/Library/Developer/CommandLineTools/usr/lib')
result = subprocess.run(['cargo','build','--release','--locked','-j','4','--message-format=json'],
                        cwd=ROOT,env=env,stdout=subprocess.PIPE,text=True,check=True)
artifacts={}
for line in result.stdout.splitlines():
    message=json.loads(line)
    if message['reason']=='compiler-artifact' and message['target']['name'] in ('datafusion','serde_json'):
        artifacts[message['target']['name']]=next(p for p in message['filenames'] if p.endswith('.rlib'))
assert len(artifacts)==2,artifacts
command=['rustc','--edition=2021','tools/inspect_parquet.rs','-L','dependency=target/release/deps','-o','.local/inspect-parquet']
for name,path in artifacts.items(): command.extend(['--extern',name+'='+path])
subprocess.run(command,cwd=ROOT,check=True)
