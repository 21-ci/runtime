#!/usr/bin/env bash
# Read-only inventory. Optional measured deltas: PID, BASE_RSS_KB, INSTANCES,
# SERVICE_DIR, BASE_DISK_BYTES, SERVICES, KIND=deno|wasm. No deployments or writes.
set -euo pipefail
python3 - <<'PY'
import json, os, pathlib, platform, shutil, subprocess, time
mem={k:int(v.split()[0])*1024 for k,v in (line.split(':',1) for line in pathlib.Path('/proc/meminfo').read_text().splitlines()) if v.strip().endswith('kB')}
disk=shutil.disk_usage(os.environ.get('DISK_PATH','/'))
cpu=next((s.split(':',1)[1].strip() for s in pathlib.Path('/proc/cpuinfo').read_text().splitlines() if s.startswith(('model name','Hardware'))),platform.machine())
r={'schema':1,'retrieved_utc':time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),'hostname':platform.node(),'kernel':platform.release(),'arch':platform.machine(),'cpu':cpu,'vcpus':os.cpu_count(),'ram_bytes':mem['MemTotal'],'available_ram_bytes':mem['MemAvailable'],'disk_total_bytes':disk.total,'disk_free_bytes':disk.free,'kind':os.getenv('KIND'),'rss_bytes':None,'instance_rss_bytes':None,'per_service_disk_bytes':None,'suggested_level_cap':None,'notes':[]}
if os.getenv('PID'):
    text=pathlib.Path('/proc/'+os.environ['PID']+'/status').read_text()
    r['rss_bytes']=next(int(s.split()[1])*1024 for s in text.splitlines() if s.startswith('VmRSS:'))
    if os.getenv('BASE_RSS_KB') and int(os.getenv('INSTANCES','0'))>0:
        r['instance_rss_bytes']=max(0,(r['rss_bytes']-int(os.environ['BASE_RSS_KB'])*1024)/int(os.environ['INSTANCES']))
if os.getenv('SERVICE_DIR') and int(os.getenv('SERVICES','0'))>0:
    size=int(subprocess.check_output(['du','-s','-B1',os.environ['SERVICE_DIR']]).split()[0])
    r['per_service_disk_bytes']=max(0,(size-int(os.getenv('BASE_DISK_BYTES','0')))/int(os.environ['SERVICES']))
caps=[]
for available,cost in [(mem['MemAvailable']*.6,r['instance_rss_bytes']),(disk.free*.7,r['per_service_disk_bytes'])]:
    if cost and cost>0: caps.append(int(available/cost))
if caps: r['suggested_level_cap']=min(caps)
else: r['notes'].append('Cap unavailable until measured RSS/disk deltas are supplied; do not infer capacity from idle inventory.')
print(json.dumps(r,indent=2))
PY
