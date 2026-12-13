#!/usr/bin/env python3
"""Serial tier benchmark. No deployment to other hosts: copy this checkout to the SUT.
All ownership is confined to ROOT/<tier>; stage is immutable during measurements.
"""
import concurrent.futures, contextlib, json, os, pathlib, shutil, signal, statistics, subprocess, sys, threading, time, urllib.error, urllib.request
from support import Cluster, create_delta, docker_disk, metrics
HERE=pathlib.Path(__file__).resolve().parent
BENCH=HERE.parent
ROOT=pathlib.Path(os.getenv('ROOT','/root/compare-tiers'))
STAGE=pathlib.Path(os.getenv('STAGE',str(ROOT/'stage')))
PORT=int(os.getenv('PORT','39080'))
LEVELS={'big':[10000,50000,100000,500000],'medium':[5000,25000,50000,100000],'small':[1000,5000,10000,25000],'small-cluster':[1000,5000,10000,25000]}
COMBOS=['sql','kv','blob','sql+kv','sql+blob','blob+kv','sql+kv+blob']

def run(args,**kwargs): return subprocess.run(list(map(str,args)),check=True,**kwargs)
def output(args): return subprocess.check_output(list(map(str,args)),text=True).strip()
def save(path,value):
    tmp=path.with_suffix(path.suffix+'.tmp')
    tmp.write_text(json.dumps(value,indent=2)+'\n')
    tmp.replace(path)
def http(path,body=None,token=None,ctype='application/json',method=None):
    req=urllib.request.Request(path,data=body,method=method,headers={'Content-Type':ctype,**({'Authorization':'Bearer '+token} if token else {})})
    with urllib.request.urlopen(req,timeout=300) as r:
        data=r.read()
        return json.loads(data) if data else None

def ready(url,pid):
    deadline=time.monotonic()+float(os.getenv('READINESS_TIMEOUT','120'))
    while time.monotonic()<deadline:
        if pid.poll() is not None: raise RuntimeError('runtime exited; see node.log')
        try:
            with urllib.request.urlopen(url,timeout=5) as response:
                if response.status==200: return
        except (OSError,ValueError): time.sleep(.2)
    raise RuntimeError('readiness deadline exceeded')

class Target:
    def __init__(self,name,work,n=0):
        self.name=name; self.work=work; self.n=n; self.proc=None; self.token=os.urandom(32).hex(); self.key=None; self.api=f'http://127.0.0.1:{PORT+1}'
        self.owned=[]; self.containers=[]; self.prefix=''; self.cluster=None
        self.invoke_url=f'http://127.0.0.1:{PORT}'
        self.cgroup=None
        if os.getenv('MEMORY_LIMIT_MB'):
            self.cgroup=pathlib.Path('/sys/fs/cgroup')/('compare-tiers-'+str(os.getpid())+'-'+os.urandom(4).hex())
            self.cgroup.mkdir()
            (self.cgroup/'memory.max').write_text(str(int(os.environ['MEMORY_LIMIT_MB'])*1024**2))
            (self.cgroup/'memory.swap.max').write_text('0')
            (self.cgroup/'memory.oom.group').write_text('1')
            save(work.parent/(work.name+'-memory.json'),{'memory_limit_mb':int(os.environ['MEMORY_LIMIT_MB'])})
        work.mkdir(parents=True,exist_ok=False)
    def enter_cgroup(self):
        if self.cgroup: (self.cgroup/'cgroup.procs').write_text(str(os.getpid()))
    def oom_kills(self):
        total=int(dict(line.split() for line in (self.cgroup/'memory.events').read_text().splitlines()).get('oom_kill','0')) if self.cgroup else 0
        if self.containers:
            state=subprocess.run(['docker','inspect',*self.containers],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True)
            states=json.loads(state.stdout or '[]')
            total+=sum(bool(c['State']['OOMKilled']) for c in states)
        return total
    def record_process(self):
        pid=self.proc.pid
        fields=pathlib.Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
        save(self.work/'process.json',{'pid':pid,'start_ticks':fields[19],'exe':os.readlink(f'/proc/{pid}/exe')})
    def start(self):
        before=time.monotonic()
        if self.name.startswith('rt-'):
            etc=self.work/'etc'; etc.mkdir(); shutil.copy(BENCH/'rt.bench.toml',etc/'rt.toml')
            env=dict(os.environ,RT_DATA=str(etc),RT_ROOT_TOKEN=self.token,RT_MASTER_KEY=os.urandom(32).hex(),RT_LOG='warn',RT__NODE__DATA_DIR=str(self.work/'data'),RT__LISTENERS__PUBLIC=f'{os.getenv("BIND","127.0.0.1")}:{PORT}',RT__LISTENERS__CONTROL=f'127.0.0.1:{PORT+1}',RT__LISTENERS__METRICS=f'127.0.0.1:{PORT+2}',RT__LISTENERS__INTERNAL=f'unix:{self.work}/rt.sock',RT__SECURITY__REQUIRE_V8_SANDBOX='false')
            self.proc=subprocess.Popen([str(STAGE/'rt'),'serve'],env=env,preexec_fn=self.enter_cgroup,stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
            self.record_process()
            ready(f'http://127.0.0.1:{PORT+2}/readyz',self.proc)
            tenant=http(self.api+'/v1/tenants',b'{"name":"tiers","plan":"pro"}',self.token)['id']
            self.key=http(self.api+f'/v1/tenants/{tenant}/keys',b'{"scopes":["services:read","services:write","deploy","invoke"]}',self.token)['secret']
        elif self.name=='workerd':
            self.workerd_config()
            self.proc=subprocess.Popen([str(STAGE/'workerd'),'serve',str(self.work/'config.capnp')],preexec_fn=self.enter_cgroup,stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
            self.record_process()
            ready(f'http://127.0.0.1:{PORT}/s/cs-0/',self.proc)
        elif self.name=='openworkers': self.start_ow()
        save(self.work/'startup.json',{'target':self.name,'level':self.n,'startup_ms':(time.monotonic()-before)*1000,'rss_bytes':self.rss()})
    def ow(self,*args):
        return output([STAGE/'ow','tiers',*args])
    def start_ow(self):
        self.env=dict(os.environ,HOME=str(self.work/'home')); pathlib.Path(self.env['HOME']).mkdir()
        suffix=str(os.getpid()); pg='tiers-pg-'+suffix; ow='tiers-ow-'+suffix; password=os.urandom(24).hex()
        self.containers=[ow,pg]; save(self.work/'containers.json',self.containers)
        versions=json.loads((STAGE/'versions.json').read_text())
        run(['docker','run','-d','--name',pg,'--network','host','--memory','128m','--memory-swap','128m','-e','POSTGRES_USER=openworkers','-e','POSTGRES_DB=openworkers','-e','POSTGRES_PASSWORD='+password,versions['postgres_image'],'-p','55439','-h','127.0.0.1'],stdout=subprocess.DEVNULL)
        deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            if subprocess.run(['docker','exec',pg,'pg_isready','-q','-p','55439','-U','openworkers'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0: break
            time.sleep(.5)
        else: raise RuntimeError('postgres not ready')
        db=f'postgres://openworkers:{password}@127.0.0.1:55439/openworkers'
        def cli(*args): return output_env([STAGE/'ow',*args],self.env)
        cli('alias','set','tiers','--db',db,'--user','tiers')
        cli('tiers','migrate','run'); cli('tiers','users','create','tiers','--system')
        self.ow=lambda *args: cli('tiers',*args)
        run(['docker','run','-d','--name',ow,'--network','host',*(['--memory',str(max(128,int(os.environ['MEMORY_LIMIT_MB'])-192))+'m','--memory-swap',str(max(128,int(os.environ['MEMORY_LIMIT_MB'])-192))+'m'] if os.getenv('MEMORY_LIMIT_MB') else []),'-e','DATABASE_URL='+db,'-e','WORKER_DOMAINS=tiers.local','-e',f'HTTP_ADDR=127.0.0.1:{PORT+10}','-e',f'INTERNAL_PORT={PORT+11}','-e',f'HTTPS_ADDR=127.0.0.1:{PORT+12}',versions['openworkers_image']],stdout=subprocess.DEVNULL)
        self.container_pid=int(output(['docker','inspect','-f','{{.State.Pid}}',ow])); self.pg_pid=int(output(['docker','inspect','-f','{{.State.Pid}}',pg]))
        # Routing proxy preserves the run.sh /s/<slug>/ URLs; its CPU/RSS is included.
        self.proc=subprocess.Popen([sys.executable,str(HERE/'proxy.py'),str(PORT),str(PORT+10)],env=dict(os.environ,BIND=os.getenv('BIND','127.0.0.1')),stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
        self.record_process()
        for i in range(self.n):
            src=self.work/f'cs-{i}.js'; src.write_text((HERE/'cs.js').read_text().replace('__IDX__',str(i)))
            self.ow('workers','create',f'cs-{i}','--language','javascript'); self.ow('workers','deploy',f'cs-{i}',src)
        ready(f'http://127.0.0.1:{PORT}/s/cs-0/',self.proc)
    def workerd_config(self):
        services=[]; bindings=[]
        for i in range(max(1,self.n)):
            (self.work/f'cs-{i}.js').write_text((HERE/'cs.js').read_text().replace('__IDX__',str(i)))
            services.append(f'(name="cs_{i}", worker=(modules=[(name="w.js",esModule=embed "cs-{i}.js")],compatibilityDate="2026-12-01"))')
            bindings.append(f'(name="cs_{i}",service="cs_{i}")')
        (self.work/'router.js').write_text('export default {fetch(req,env){const m=new URL(req.url).pathname.match(/^\\/s\\/cs-(\\d+)\\//); return m && env[`cs_${m[1]}`] ? env[`cs_${m[1]}`].fetch(req) : new Response("not found",{status:404});}};')
        services.append('(name="main",worker=(modules=[(name="w.js",esModule=embed "router.js")],compatibilityDate="2026-12-01",bindings=['+','.join(bindings)+']))')
        (self.work/'config.capnp').write_text('using Workerd = import "/workerd/workerd.capnp"; const config :Workerd.Config = (services=['+','.join(services)+f'],sockets=[(name="http",address="{os.getenv("BIND","127.0.0.1")}:{PORT}",http=(),service="main")]);')
    def deploy(self,slug,source):
        runtime='wasm' if self.name=='rt-wasm' else 'deno'
        sid=http(self.api+'/v1/services',json.dumps({'slug':slug,'runtime':runtime,'limits':{'cpu_ms':5000,'wall_ms':60000,'memory_mb':128}}).encode(),self.key)['id']
        http(self.api+f'/v1/services/{sid}/versions?activate=1&compile=lazy',source,self.key,'application/wasm' if runtime=='wasm' else 'application/typescript')
    def rss(self):
        total=0
        for pid in self.pids():
            try: total+=next(int(s.split()[1])*1024 for s in pathlib.Path(f'/proc/{pid}/status').read_text().splitlines() if s.startswith('VmRSS:'))
            except (FileNotFoundError,StopIteration): pass
        return total
    def pids(self): return ([self.proc.pid] if self.proc else [])+[getattr(self,k) for k in ('container_pid','pg_pid') if hasattr(self,k)]
    def metric_snapshot(self):
        return {'local':metrics(f'http://127.0.0.1:{PORT+2}/metrics')} if self.name.startswith('rt-') else {}
    def disk_snapshot(self):
        containers=docker_disk(self.containers)
        directory=disk(self.work)
        return {'directory_bytes':directory,'docker':containers,'total_bytes':directory+containers['writable_bytes']+containers['mount_bytes']}
    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try: self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired: self.proc.kill(); self.proc.wait()
        for c in self.containers:
            if subprocess.run(['docker','inspect',c],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0:
                subprocess.run(['docker','rm','-f','-v',c],check=True,stdout=subprocess.DEVNULL)
        if self.cgroup:
            save(self.work/'cgroup-events.json',dict(line.split() for line in (self.cgroup/'memory.events').read_text().splitlines()))
            self.cgroup.rmdir()

class ClusterTarget(Target):
    """Use the existing leader API; never launch, stop or configure cluster nodes."""
    def __init__(self,name,work,n):
        super().__init__(name,work,n)
        self.cluster=Cluster(os.environ['CLUSTER_CONFIG'])
        self.key=self.cluster.key
        self.prefix='tiers-'+os.urandom(8).hex()+'-'
        self.journal=self.work/'services.jsonl'
        self.journal.touch()
        self.invoke_url=self.cluster.nodes[0]['invoke_url'].rstrip('/')
    def start(self):
        self.api,views=self.cluster.leader()
        self.cluster.before=views
        save(self.work/'cluster-before.json',views)
        save(self.work/'cluster-config.json',self.cluster.nodes)
        save(self.work/'startup.json',{'target':self.name,'level':self.n,'startup_ms':None,'rss_bytes':None,'reason':'Existing cluster is not restarted'})
    def deploy(self,slug,source):
        runtime='wasm' if self.name=='rt-wasm' else 'deno'
        service=self.cluster.request(self.api+'/v1/services',self.key,json.dumps({'slug':self.prefix+slug,'runtime':runtime,'limits':{'cpu_ms':5000,'wall_ms':60000,'memory_mb':128}}).encode())
        with self.journal.open('a') as journal:
            journal.write(json.dumps({'id':service['id'],'slug':self.prefix+slug})+'\n')
            journal.flush()
            os.fsync(journal.fileno())
        self.cluster.request(self.api+f'/v1/services/{service["id"]}/versions?activate=1&compile=lazy',self.key,source,ctype='application/wasm' if runtime=='wasm' else 'application/typescript')
    def metric_snapshot(self): return self.cluster.metrics()
    def disk_snapshot(self):
        nodes=self.cluster.disk()
        return {'nodes':nodes,'total_bytes':sum(nodes.values()),'scope':'whole existing cluster data directories; includes pre-existing data'}
    def stop(self):
        self.cluster.delete_owned(self.journal)
        _,views=self.cluster.leader()
        save(self.work/'cluster-after.json',views)

def output_env(args,env): return subprocess.check_output(list(map(str,args)),text=True,env=env).strip()
def disk(path): return int(output(['du','-s','-B1',path]).split()[0])
def vm_oom():
    return next(int(s.split()[1]) for s in pathlib.Path('/proc/vmstat').read_text().splitlines() if s.startswith('oom_kill '))

def measure(target,tier,out,case,level,mix,c,rep,load,host,secs,mode='random',path=''):
    tag=f'{target.name}-{case}-{level}-{mix}-c{c}-r{rep}-{mode}'; raw=out/(tag+'.json'); samples=[]; stopped=threading.Event(); oom=vm_oom(); ticks=os.sysconf('SC_CLK_TCK'); previous={}; previous_time=time.monotonic(); reason=[]
    before_metrics=target.metric_snapshot()
    save(out/(tag+'.metrics-before.json'),before_metrics)
    initial_nodes=target.cluster.samples() if target.cluster else None
    def sample():
        nonlocal previous_time,previous
        while not stopped.is_set():
            now=time.monotonic(); current={}
            if target.cluster:
                try:
                    nodes=target.cluster.samples()
                    elapsed=max(.001,time.monotonic()-previous_time)
                    old=previous or initial_nodes
                    cpu=sum(max(0,n['ticks']-old[k]['ticks'])/n['clk'] for k,n in nodes.items())/elapsed*100/sum(n['vcpus'] for n in nodes.values())
                    samples.append({'t':now,'cpu_pct':cpu,'rss_bytes':sum(n['rss_bytes'] for n in nodes.values()),'nodes':nodes})
                    for key,node in nodes.items():
                        if node['oom']>initial_nodes[key]['oom']: reason.append('OOM on '+key)
                        if node['disk_free']<max(512*1024**2,node['disk_total']*.05): reason.append('disk stop on '+key)
                    previous=nodes; previous_time=time.monotonic()
                except Exception as error: reason.append('cluster telemetry failed: '+type(error).__name__)
                if reason: break
                stopped.wait(1)
                continue
            for pid in target.pids():
                try:
                    fields=pathlib.Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split(); current[pid]=int(fields[11])+int(fields[12])
                except OSError: pass
            cpu=sum(max(0,v-previous.get(pid,v)) for pid,v in current.items())/ticks/max(.001,now-previous_time)*100/(os.cpu_count() or 1)
            samples.append({'t':now,'cpu_pct':cpu,'rss_bytes':target.rss()}); previous=current; previous_time=now
            if vm_oom()>oom or target.oom_kills()>0: reason.append('OOM')
            if shutil.disk_usage(target.work).free<max(512*1024**2,shutil.disk_usage(target.work).total*.05): reason.append('disk free below 5% or 512 MiB')
            if target.proc.poll() is not None: reason.append('runtime exited')
            if reason: break
            stopped.wait(.5)
    thread=threading.Thread(target=sample); thread.start()
    args=[sys.executable,str(HERE/'load.py'),'--host',host,'--port',PORT,'--n',max(1,level),'--conc',c,'--secs',secs,'--mix',mix,'--mode',mode]
    args+=['--prefix',target.prefix+'cs-']
    if path: args+=['--path',path]
    if target.cluster: args+=['--endpoints',json.dumps([n['invoke_url'] for n in target.cluster.nodes],separators=(',',':'))]
    if load!='local':
        import shlex
        args=['ssh','-o','BatchMode=yes',load,shlex.join(['python3','/opt/bench/tiers-load.py',*map(str,args[2:])])]
    proc=subprocess.Popen(list(map(str,args)),stdout=open(raw,'w'),stderr=open(out/(tag+'.stderr'),'w'))
    try:
        while proc.poll() is None:
            if reason: proc.terminate(); break
            stopped.wait(.2)
        proc.wait(timeout=10)
    finally: stopped.set(); thread.join()
    after_metrics=target.metric_snapshot()
    save(out/(tag+'.metrics-after.json'),after_metrics)
    creates,creates_reason=create_delta(before_metrics,after_metrics,target.name)
    footprint=target.disk_snapshot()
    save(out/(tag+'.disk.json'),footprint)
    row={'tier':tier,'target':target.name,'case':case,'level':level,'mix':mix,'conc':c,'rep':rep,'secs':secs,'mode':mode,'raw':raw.name,'disk_bytes':footprint['total_bytes'],'disk_scope':footprint.get('scope','owned directory + Docker writable layers + mounts; image footprint separate'),'docker_image_bytes':footprint.get('docker',{}).get('image_bytes'),'server_cpu_avg_pct':statistics.mean(s['cpu_pct'] for s in samples) if samples else None,'server_cpu_peak_pct':max((s['cpu_pct'] for s in samples),default=None),'rss_peak_bytes':max((s['rss_bytes'] for s in samples),default=None),'creates':creates,'creates_reason':creates_reason,'creates_scope':'whole runtime(s), including concurrent non-benchmark traffic' if target.cluster else 'whole isolated benchmark runtime'}
    save(out/(tag+'.samples.json'),samples)
    if proc.returncode==0:
        result=json.loads(raw.read_text()); row.update(result)
        if (result['all'].get('p99') or 0)>5000: reason.append('p99 > 5000 ms')
    else: reason.append('load client failed')
    row['stop_reason']='; '.join(reason) or None
    with (out/'results.jsonl').open('a') as f: f.write(json.dumps(row)+'\n')
    for node,text in after_metrics.items():
        (out/(tag+'.'+node.replace('/','_').replace(':','_')+'.prom')).write_text(text)
    if reason: raise RuntimeError(row['stop_reason'])

def main(tier):
    if tier not in LEVELS: raise SystemExit('unknown tier')
    dry=os.getenv('DRY_RUN')=='1'
    if dry and os.getenv('LOAD','local')!='local': raise SystemExit('dry run must use local client')
    clustered=tier=='small-cluster'
    if clustered:
        if dry: raise SystemExit('No cluster dry run authorized; prepare only')
        for required in ['CLUSTER_CONFIG','CLUSTER_TOKEN_FILE','CLUSTER_TENANT_KEY_FILE']:
            if not os.getenv(required): raise SystemExit(required+' required')
    out=ROOT/tier/time.strftime('%Y%m%d-%H%M%S'); out.mkdir(parents=True,exist_ok=False)
    run([HERE/'calibrate.sh'],stdout=open(out/'inventory.json','w'))
    levels=[2] if dry else list(map(int,os.getenv('LEVELS',' '.join(map(str,LEVELS[tier]))).split()))
    concs=[2] if dry else list(map(int,os.getenv('CONCS','10 50' if tier.startswith('small') else '10 50 200').split()))
    targets=os.getenv('TARGETS','rt-deno rt-wasm' if clustered else 'rt-deno workerd' if dry else 'rt-deno rt-wasm workerd openworkers').split()
    if clustered and set(targets)-{'rt-deno','rt-wasm'}: raise SystemExit('Existing rt cluster adapter supports only rt-deno/rt-wasm; no other engines are installed into it')
    if clustered:
        for engine in ('workerd','openworkers'):
            for case in ['cs',*[f'data-{cat}-{combo}' for cat in ('read','write','rw') for combo in COMBOS]]:
                with (out/'results.jsonl').open('a') as f:
                    f.write(json.dumps({'tier':tier,'target':engine,'case':case,'level':0,'na_reason':'Existing OCI cluster runs rt; standalone engines have no compatible membership adapter'})+'\n')
    if dry and set(targets)-{'rt-deno','workerd'}: raise SystemExit('dry run only supports rt-deno/workerd')
    load='local' if dry else os.getenv('LOAD','root@2.29.181.252' if tier=='medium' else 'root@195.201.39.153')
    if not dry and load=='local': raise SystemExit('full comparison requires a separate load host')
    host='127.0.0.1' if dry else os.environ['SUT_IP']
    if not dry:
        run(['ssh',load,'mkdir -p /opt/bench'])
        run(['scp',HERE/'load.py',load+':/opt/bench/tiers-load.py'])
        os.environ['BIND']='0.0.0.0'
        if not os.getenv('LOAD_IP'): raise SystemExit('LOAD_IP required to restrict public listener')
    save(out/'settings.json',{'tier':tier,'dry_run':dry,'levels':levels,'concs':concs,'targets':targets,'load':load,'sut_ip':host,'secs':3 if dry else float(os.getenv('SECS','30')),'reps':1 if dry else int(os.getenv('REPS','2'))})
    firewall=[]
    try:
        if not dry and not clustered:
            comment='compare-tiers-'+out.name
            firewall=[['INPUT','-p','tcp','-s',os.environ['LOAD_IP'],'--dport',str(PORT),'-m','comment','--comment',comment,'-j','ACCEPT'],['INPUT','!','-i','lo','-p','tcp','--dport',str(PORT),'-m','comment','--comment',comment,'-j','DROP']]
            save(out/'firewall.json',firewall)
            for rule in reversed(firewall): run(['iptables','-I',*rule])
        for name in targets:
            for level in levels:
                t=(ClusterTarget if clustered else Target)(name,out/f'{name}-{level}',level)
                try:
                    t.start(); baseline=t.rss(); base_disk=disk(t.work)
                    if os.getenv('BUILD_SHA'):
                        save(t.work/'build.json',{'sha':os.environ['BUILD_SHA'],'binary_sha256':output(['sha256sum',STAGE/'rt']).split()[0]})
                    if name.startswith('rt-'):
                        for i in range(level):
                            source=(STAGE/'wasm'/'tiers.wasm').read_bytes() if name=='rt-wasm' else (BENCH/'svc/cs.ts').read_text().replace('__IDX__',str(i)).encode()
                            t.deploy(f'cs-{i}',source)
                    measure(t,tier,out,'cs',level,'uniform',min(8,concs[0]),0,load,host,3 if dry else 30,mode='first')
                    if clustered:
                        save(t.work/'calibration.json',{'nodes':t.cluster.samples(),'disk':t.disk_snapshot(),'note':'Existing processes are not restarted; RSS includes pre-existing services'})
                    else:
                        calibration=dict(os.environ,PID=str(t.proc.pid),BASE_RSS_KB=str(baseline//1024),INSTANCES=str(level),SERVICE_DIR=str(t.work),BASE_DISK_BYTES=str(base_disk),SERVICES=str(level),KIND='wasm' if name=='rt-wasm' else 'deno')
                        run([HERE/'calibrate.sh'],env=calibration,stdout=open(t.work/'calibration.json','w'))
                    for mix in ['uniform','skewed']:
                        for c in concs:
                            for rep in range(1,(1 if dry else int(os.getenv('REPS','2')))+1): measure(t,tier,out,'cs',level,mix,c,rep,load,host,3 if dry else float(os.getenv('SECS','30')))
                    if level==levels[0] and not dry:
                        for cat in ['read','write','rw']:
                            for combo in COMBOS:
                                case=f'data-{cat}-{combo}'; slug='b-'+cat+'-'+combo.replace('+','-')
                                if not name.startswith('rt-'):
                                    with (out/'results.jsonl').open('a') as f: f.write(json.dumps({'tier':tier,'target':name,'case':case,'level':0,'na_reason':'std:sql/std:kv/std:blob unavailable in standalone engine; no external storage emulator substituted'})+'\n')
                                    continue
                                source=(STAGE/'wasm'/f'{cat}-{combo}.wasm').read_bytes() if name=='rt-wasm' else (BENCH/'svc/data.ts').read_text().replace('__MODE__',cat).replace('__STORES__',combo).encode()
                                t.deploy(slug,source)
                                for part in range(10): http(f'{t.invoke_url}/s/{t.prefix}{slug}/seed?part={part}')
                                save(t.work/(slug+'-count.json'),http(f'{t.invoke_url}/s/{t.prefix}{slug}/count'))
                                for c in concs:
                                    for rep in range(1,(1 if dry else int(os.getenv('REPS','2')))+1): measure(t,tier,out,case,1,'uniform',c,rep,load,host,3 if dry else float(os.getenv('SECS','30')),path=f'/s/{t.prefix}{slug}/')
                except Exception as error:
                    detail=('subprocess exit '+str(error.returncode)) if isinstance(error,subprocess.CalledProcessError) else str(error)
                    if t.oom_kills(): detail='OOM: '+detail
                    save(out/f'{name}-{level}-stopped.json',{'reason':detail})
                    with (out/'results.jsonl').open('a') as f:
                        f.write(json.dumps({'tier':tier,'target':name,'case':'remaining-levels','level':level,'na_reason':'Target stopped: '+detail})+'\n')
                        if level==levels[0]:
                            for cat in ('read','write','rw'):
                                for combo in COMBOS:
                                    f.write(json.dumps({'tier':tier,'target':name,'case':f'data-{cat}-{combo}','level':0,'na_reason':'Target stopped before completing data matrix: '+detail})+'\n')
                    break
                finally: t.stop()
    finally:
        for rule in firewall: subprocess.run(['iptables','-D',*rule],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        run([sys.executable,HERE/'report.py',out,'--output',out/'compare-tiers.md'])
    print(out)

if __name__=='__main__':
    if sys.argv[1]=='run': main(sys.argv[2])
    else: raise SystemExit('use run-tier.sh')
