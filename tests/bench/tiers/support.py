"""Ownership-scoped benchmark support; no cluster membership/configuration mutations."""
import concurrent.futures, json, os, pathlib, shlex, subprocess, urllib.error, urllib.request

CREATE_METRICS={'rt-deno':'rt_deno_isolate_create_seconds_count','rt-wasm':'rt_wasm_instantiate_seconds_count'}

def counter(text,name):
    values=[]
    for line in text.splitlines():
        if line.startswith(name+' ') or line.startswith(name+'{'):
            values.append(float(line.split()[1]))
    return sum(values) if values else None

def create_delta(before,after,target):
    name=CREATE_METRICS.get(target)
    if not name: return None,'Standalone engine exposes no equivalent create counter'
    if set(before)!=set(after): return None,'Metric endpoint set changed during measurement'
    total=0
    for node in before:
        a,b=counter(before[node],name),counter(after[node],name)
        if a is None or b is None: return None,'Create counter missing from a metric endpoint'
        if b<a: return None,'Create counter reset during measurement'
        total+=b-a
    return int(total),None

def metrics(url):
    with urllib.request.urlopen(url,timeout=10) as response: return response.read().decode()

def docker_disk(names):
    """Writable layers + allocated owned mount bytes, deduplicated by mount source.
    Images are a separate shared footprint; never attribute shared images per service.
    """
    if not names: return {'writable_bytes':0,'mount_bytes':0,'image_bytes':0,'containers':[]}
    data=json.loads(subprocess.check_output(['docker','inspect','--size',*names],text=True))
    mounts=set(); images={}; details=[]; writable=0; mount_bytes=0
    for item in data:
        size=item.get('SizeRw')
        if size is None: raise RuntimeError('Docker did not supply writable-layer size')
        writable+=size
        details.append({'name':item['Name'],'writable_bytes':size,'image':item['Image']})
        images[item['Image']]=None
        for mount in item.get('Mounts',[]):
            source=mount.get('Source')
            if source and source not in mounts:
                mounts.add(source)
                mount_bytes+=int(subprocess.check_output(['du','-s','-B1',source],text=True).split()[0])
    for image in images:
        images[image]=int(subprocess.check_output(['docker','image','inspect','--format','{{.Size}}',image],text=True))
    return {'writable_bytes':writable,'mount_bytes':mount_bytes,'image_bytes':sum(images.values()),'mount_sources':sorted(mounts),'images':images,'containers':details}

# Read-only one-shot remote telemetry. Input is numeric PID and an explicit data path.
REMOTE_SAMPLE='''import json,os,pathlib,sys
p=pathlib.Path('/proc/'+sys.argv[1]); fields=(p/'stat').read_text().rsplit(')',1)[1].split()
rss=next(int(s.split()[1])*1024 for s in (p/'status').read_text().splitlines() if s.startswith('VmRSS:'))
oom=next(int(s.split()[1]) for s in pathlib.Path('/proc/vmstat').read_text().splitlines() if s.startswith('oom_kill '))
v=os.statvfs(sys.argv[2]); print(json.dumps(dict(ticks=int(fields[11])+int(fields[12]),rss_bytes=rss,oom=oom,disk_free=v.f_bavail*v.f_frsize,disk_total=v.f_blocks*v.f_frsize,vcpus=os.cpu_count(),clk=os.sysconf('SC_CLK_TCK'))))'''

def remote_sample(node):
    cmd='python3 -c '+shlex.quote(REMOTE_SAMPLE)+' '+str(int(node['pid']))+' '+shlex.quote(node['data_dir'])
    return json.loads(subprocess.check_output(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=10',node['ssh'],cmd],text=True,timeout=20))

class Cluster:
    def __init__(self,config):
        self.config_path=pathlib.Path(config).resolve(); self.nodes=json.loads(self.config_path.read_text())
        if len(self.nodes)!=2: raise ValueError('small-cluster requires exactly two configured nodes')
        self.token=pathlib.Path(os.environ['CLUSTER_TOKEN_FILE']).read_text().strip()
        self.key=pathlib.Path(os.environ['CLUSTER_TENANT_KEY_FILE']).read_text().strip()
        self.before=None
        self.members_before=None
    def request(self,url,token=None,body=None,method=None,ctype='application/json'):
        req=urllib.request.Request(url,data=body,method=method,headers={'Authorization':'Bearer '+(token or self.token),'Content-Type':ctype})
        with urllib.request.urlopen(req,timeout=300) as response:
            data=response.read(); return json.loads(data) if data else None
    def leader(self):
        views=[self.request(n['control_url'].rstrip('/')+'/v1/cluster') for n in self.nodes]
        ids={v['node_id'] for v in views}; clusters={v['cluster_id'] for v in views}; leaders={v['leader_id'] for v in views}
        if len(ids)!=2 or len(clusters)!=1 or None in clusters or len(leaders)!=1 or None in leaders or not all(v['has_quorum'] for v in views):
            raise RuntimeError('existing two-node cluster is not converged with quorum')
        for node,view in zip(self.nodes,views):
            if view['node_id']==view['leader_id']:
                members=self.request(node['control_url'].rstrip('/')+'/v1/cluster/nodes')
                members=members if isinstance(members,list) else members['items']
                if {m['id'] for m in members if m['role']!='witness'}!=ids:
                    raise RuntimeError('configured nodes must be exactly the existing data members (witnesses retained)')
                membership={(m['id'],m['role']) for m in members}
                if self.members_before is None: self.members_before=membership
                elif membership!=self.members_before: raise RuntimeError('existing cluster membership changed')
                return node['control_url'].rstrip('/'),views
        raise RuntimeError('leader is not among configured nodes')
    def samples(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            return dict(zip((n['ssh'] for n in self.nodes),pool.map(remote_sample,self.nodes)))
    def metrics(self): return {n['ssh']:metrics(n['metrics_url']) for n in self.nodes}
    def disk(self):
        values={}
        for node in self.nodes:
            cmd='du -s -B1 '+shlex.quote(node['data_dir'])
            values[node['ssh']]=int(subprocess.check_output(['ssh',node['ssh'],cmd],text=True).split()[0])
        return values
    def delete_owned(self,journal):
        path=pathlib.Path(journal)
        owned=[json.loads(line) for line in path.read_text().splitlines() if line.strip()]
        deleted=path.with_name('services.deleted.jsonl')
        done={json.loads(line)['id'] for line in deleted.read_text().splitlines() if line.strip()} if deleted.exists() else set()
        failures=[]
        api,_=self.leader()
        for service in owned:
            if service['id'] in done: continue
            if not service['slug'].startswith('tiers-'): raise RuntimeError('refusing non-benchmark service journal')
            try: self.request(api+'/v1/services/'+service['id'],self.key,method='DELETE')
            except urllib.error.HTTPError as error:
                if error.code!=404: failures.append(service['id']); continue
            # Confirm deletion before removing recovery ownership.
            try: self.request(api+'/v1/services/'+service['id'],self.key)
            except urllib.error.HTTPError as error:
                if error.code!=404: raise
            else: failures.append(service['id']); continue
            with deleted.open('a') as log:
                log.write(json.dumps({'id':service['id']})+'\n');log.flush();os.fsync(log.fileno())
        if failures: raise RuntimeError('benchmark services remain: '+','.join(failures))
        _,after=self.leader()
        if self.before and {(v['cluster_id'],v['node_id']) for v in after}!={(v['cluster_id'],v['node_id']) for v in self.before}: raise RuntimeError('cluster identity changed during benchmark')
