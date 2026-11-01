#!/usr/bin/env python3
"""Reversibly pause the user-authorized application workloads, retaining PVCs."""
import argparse
import json
import os
import subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
ENV=dict(os.environ,KUBECONFIG=str(ROOT/'.local/cloud/oracle-oke'))
BACKUP=ROOT/'.local/cloud/workloads-before-benchmark.json'
NAMESPACES=('agentgateway-system','ate-system','kagent','podcertificate-controller-system')
LABEL='pg-analytics-benchmark-paused'
def kubectl(*args):
    return subprocess.check_output(['kubectl',*args],env=ENV,text=True)
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--restore',action='store_true')
    args=parser.parse_args()
    if args.restore:
        items=json.loads(BACKUP.read_text())['items']
    else:
        if BACKUP.exists():
            raise SystemExit('Backup already exists; inspect it before repeating pause.')
        items=[]
        for namespace in NAMESPACES:
            items.extend(json.loads(kubectl('-n',namespace,'get','deployments,statefulsets,daemonsets','-o','json'))['items'])
        BACKUP.parent.mkdir(parents=True,exist_ok=True)
        with os.fdopen(os.open(BACKUP,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as f:
            json.dump(dict(items=items),f,indent=2)
    for item in items:
        namespace=item['metadata']['namespace']
        name=item['metadata']['name']
        kind=item['kind'].lower()
        if kind=='daemonset':
            previous=item['spec']['template']['spec'].get('nodeSelector',{}).get(LABEL)
            patch={'spec':{'template':{'spec':{'nodeSelector':{LABEL:previous if args.restore else 'true'}}}}}
            result=kubectl('-n',namespace,'patch',kind,name,'--type=merge','-p',json.dumps(patch))
        else:
            replicas=item['spec'].get('replicas',1) if args.restore else 0
            result=kubectl('-n',namespace,'scale',kind,name,'--replicas='+str(replicas))
        print(result.strip(),flush=True)
if __name__=='__main__':main()
