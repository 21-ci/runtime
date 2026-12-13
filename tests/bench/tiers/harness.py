#!/usr/bin/env python3
"""Serial tier benchmark. No deployment to other hosts: copy this checkout to the SUT.
All ownership is confined to ROOT/<tier>; stage is immutable during measurements.
"""
import concurrent.futures, contextlib, json, os, pathlib, shutil, signal, statistics, subprocess, sys, threading, time, urllib.error, urllib.request
HERE=pathlib.Path(__file__).resolve().parent
BENCH=HERE.parent
ROOT=pathlib.Path(os.getenv('ROOT','/root/compare-tiers'))
STAGE=pathlib.Path(os.getenv('STAGE',str(ROOT/'stage')))
PORT=int(os.getenv('PORT','39080'))
LEVELS={'big':[10000,50000,100000,500000],'medium':[5000,25000,50000,100000],'small':[1000,5000,10000,25000],'small-cluster':[1000,5000,10000,25000]}
COMBOS=['sql','kv','blob','sql+kv','sql+blob','blob+kv','sql+kv+blob']

def run(args,**kwargs): return subprocess.run(list(map(str,args)),check=True,**kwargs)
def output(args): return subprocess.check_output(list(map(str,args)),text=True).strip()
def save(path,value): path.write_text(json.dumps(value,indent=2)+'\n')
def http(path,body=None,token=None,ctype='application/json',method=None):
    req=urllib.request.Request(path,data=body,method=method,headers={'Content-Type':ctype,**({'Authorization':'Bearer '+token} if token else {})})
    with urllib.request.urlopen(req,timeout=300) as r:
        data=r.read()
        return json.loads(data) if data else None

def ready(url,pid):
    deadline=time.monotonic()+120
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
        self.owned=[]; self.containers=[]; work.mkdir(parents=True,exist_ok=False)
    def start(self):
        before=time.monotonic()
        if self.name.startswith('rt-'):
            etc=self.work/'etc'; etc.mkdir(); shutil.copy(BENCH/'rt.bench.toml',etc/'rt.toml')
            env=dict(os.environ,RT_DATA=str(etc),RT_ROOT_TOKEN=self.token,RT_MASTER_KEY=os.urandom(32).hex(),RT_LOG='warn',RT__NODE__DATA_DIR=str(self.work/'data'),RT__LISTENERS__PUBLIC=f'{os.getenv("BIND","127.0.0.1")}:{PORT}',RT__LISTENERS__CONTROL=f'127.0.0.1:{PORT+1}',RT__LISTENERS__METRICS=f'127.0.0.1:{PORT+2}',RT__LISTENERS__INTERNAL=f'unix:{self.work}/rt.sock',RT__SECURITY__REQUIRE_V8_SANDBOX='false')
            self.proc=subprocess.Popen([str(STAGE/'rt'),'serve'],env=env,stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
            ready(f'http://127.0.0.1:{PORT+2}/readyz',self.proc)
            tenant=http(self.api+'/v1/tenants',b'{"name":"tiers","plan":"pro"}',self.token)['id']
            self.key=http(self.api+f'/v1/tenants/{tenant}/keys',b'{"scopes":["services:read","services:write","deploy","invoke"]}',self.token)['secret']
        elif self.name=='workerd':
            self.workerd_config()
            self.proc=subprocess.Popen([str(STAGE/'workerd'),'serve',str(self.work/'config.capnp')],stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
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
        run(['docker','run','-d','--name',pg,'-p','127.0.0.1:55439:5432','-e','POSTGRES_USER=openworkers','-e','POSTGRES_DB=openworkers','-e','POSTGRES_PASSWORD='+password,versions['postgres_image']],stdout=subprocess.DEVNULL)
        deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            if subprocess.run(['docker','exec',pg,'pg_isready','-q','-U','openworkers'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0: break
            time.sleep(.5)
        else: raise RuntimeError('postgres not ready')
        db=f'postgres://openworkers:{password}@127.0.0.1:55439/openworkers'
        def cli(*args): return output_env([STAGE/'ow',*args],self.env)
        cli('alias','set','tiers','--db',db,'--user','tiers')
        cli('tiers','migrate'); cli('tiers','users','create','tiers','--system')
        self.ow=lambda *args: cli('tiers',*args)
        run(['docker','run','-d','--name',ow,'--network','host','-e','DATABASE_URL='+db,'-e','WORKER_DOMAINS=tiers.local','-e',f'HTTP_ADDR=127.0.0.1:{PORT+10}','-e',f'INTERNAL_PORT={PORT+11}','-e',f'HTTPS_ADDR=127.0.0.1:{PORT+12}',versions['openworkers_image']],stdout=subprocess.DEVNULL)
        self.container_pid=int(output(['docker','inspect','-f','{{.State.Pid}}',ow])); self.pg_pid=int(output(['docker','inspect','-f','{{.State.Pid}}',pg]))
        # Routing proxy preserves the run.sh /s/<slug>/ URLs; its CPU/RSS is included.
        self.proc=subprocess.Popen([sys.executable,str(HERE/'proxy.py'),str(PORT),str(PORT+10)],env=dict(os.environ,BIND=os.getenv('BIND','127.0.0.1')),stdout=open(self.work/'node.log','w'),stderr=subprocess.STDOUT)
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
    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try: self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired: self.proc.kill(); self.proc.wait()
        for c in self.containers: subprocess.run(['docker','rm','-f',c],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)

def output_env(args,env): return subprocess.check_output(list(map(str,args)),text=True,env=env).strip()
def disk(path): return int(output(['du','-s','-B1',path]).split()[0])
def vm_oom():
    return next(int(s.split()[1]) for s in pathlib.Path('/proc/vmstat').read_text().splitlines() if s.startswith('oom_kill '))

def measure(target,tier,out,case,level,mix,c,rep,load,host,secs,mode='random',path=''):
    tag=f'{target.name}-{case}-{level}-{mix}-c{c}-r{rep}-{mode}'; raw=out/(tag+'.json'); samples=[]; stopped=threading.Event(); oom=vm_oom(); ticks=os.sysconf('SC_CLK_TCK'); previous={}; previous_time=time.monotonic(); reason=[]
    def sample():
        nonlocal previous_time,previous
        while not stopped.is_set():
            now=time.monotonic(); current={}
            for pid in target.pids():
                try:
                    fields=pathlib.Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split(); current[pid]=int(fields[11])+int(fields[12])
                except OSError: pass
            cpu=sum(max(0,v-previous.get(pid,v)) for pid,v in current.items())/ticks/max(.001,now-previous_time)*100/(os.cpu_count() or 1)
            samples.append({'t':now,'cpu_pct':cpu,'rss_bytes':target.rss()}); previous=current; previous_time=now
            if vm_oom()>oom: reason.append('OOM')
            if shutil.disk_usage(target.work).free<max(512*1024**2,shutil.disk_usage(target.work).total*.05): reason.append('disk free below 5% or 512 MiB')
            if target.proc.poll() is not None: reason.append('runtime exited')
            if reason: break
            stopped.wait(.5)
    thread=threading.Thread(target=sample); thread.start()
    args=[sys.executable,str(HERE/'load.py'),'--host',host,'--port',PORT,'--n',max(1,level),'--conc',c,'--secs',secs,'--mix',mix,'--mode',mode]
    if path: args+=['--path',path]
    if load!='local': args=['ssh','-o','BatchMode=yes',load,'python3','/opt/bench/tiers-load.py',*map(str,args[2:])]
    proc=subprocess.Popen(list(map(str,args)),stdout=open(raw,'w'),stderr=open(out/(tag+'.stderr'),'w'))
    try:
        while proc.poll() is None:
            if reason: proc.terminate(); break
            stopped.wait(.2)
        proc.wait(timeout=10)
    finally: stopped.set(); thread.join()
    row={'tier':tier,'target':target.name,'case':case,'level':level,'mix':mix,'conc':c,'rep':rep,'secs':secs,'mode':mode,'raw':raw.name,'disk_bytes':disk(target.work),'server_cpu_avg_pct':statistics.mean(s['cpu_pct'] for s in samples) if samples else None,'server_cpu_peak_pct':max((s['cpu_pct'] for s in samples),default=None),'rss_peak_bytes':max((s['rss_bytes'] for s in samples),default=None),'creates':None,'creates_reason':'No comparable create counter exposed by all runtimes; rt raw Prometheus snapshots retained'}
    save(out/(tag+'.samples.json'),samples)
    if proc.returncode==0:
        result=json.loads(raw.read_text()); row.update(result)
        if (result['all'].get('p99') or 0)>5000: reason.append('p99 > 5000 ms')
    else: reason.append('load client failed')
    row['stop_reason']='; '.join(reason) or None
    with (out/'results.jsonl').open('a') as f: f.write(json.dumps(row)+'\n')
    if target.name.startswith('rt-'):
        try: (out/(tag+'.prom')).write_bytes(urllib.request.urlopen(f'http://127.0.0.1:{PORT+2}/metrics',timeout=5).read())
        except OSError: pass
    if reason: raise RuntimeError(row['stop_reason'])

def main(tier):
    if tier not in LEVELS: raise SystemExit('unknown tier')
    dry=os.getenv('DRY_RUN')=='1'
    if dry and os.getenv('LOAD','local')!='local': raise SystemExit('dry run must use local client')
    if tier=='small-cluster': raise SystemExit('N/A: single-node adapters cannot represent an existing OCI cluster; refusing to alter its configuration')
    out=ROOT/tier/time.strftime('%Y%m%d-%H%M%S'); out.mkdir(parents=True,exist_ok=False)
    run([HERE/'calibrate.sh'],stdout=open(out/'inventory.json','w'))
    levels=[2] if dry else list(map(int,os.getenv('LEVELS',' '.join(map(str,LEVELS[tier]))).split()))
    concs=[2] if dry else list(map(int,os.getenv('CONCS','10 50' if tier.startswith('small') else '10 50 200').split()))
    targets=os.getenv('TARGETS','rt-deno workerd' if dry else 'rt-deno rt-wasm workerd openworkers').split()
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
        if not dry:
            firewall=[['INPUT','-p','tcp','-s',os.environ['LOAD_IP'],'--dport',str(PORT),'-j','ACCEPT'],['INPUT','!','-i','lo','-p','tcp','--dport',str(PORT),'-j','DROP']]
            for rule in reversed(firewall): run(['iptables','-I',*rule])
        for name in targets:
            for level in levels:
                t=Target(name,out/f'{name}-{level}',level)
                try:
                    t.start(); baseline=t.rss(); base_disk=disk(t.work)
                    if name.startswith('rt-'):
                        for i in range(level):
                            source=(STAGE/'wasm'/'tiers.wasm').read_bytes() if name=='rt-wasm' else (BENCH/'svc/cs.ts').read_text().replace('__IDX__',str(i)).encode()
                            t.deploy(f'cs-{i}',source)
                    measure(t,tier,out,'cs',level,'uniform',min(8,concs[0]),0,load,host,3 if dry else 30,mode='first')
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
                                for part in range(10): http(f'http://127.0.0.1:{PORT}/s/{slug}/seed?part={part}')
                                save(t.work/(slug+'-count.json'),http(f'http://127.0.0.1:{PORT}/s/{slug}/count'))
                                for c in concs:
                                    for rep in range(1,(1 if dry else int(os.getenv('REPS','2')))+1): measure(t,tier,out,case,1,'uniform',c,rep,load,host,3 if dry else float(os.getenv('SECS','30')),path=f'/s/{slug}/')
                except Exception as error:
                    save(out/f'{name}-{level}-stopped.json',{'reason':str(error)}); raise
                finally: t.stop()
    finally:
        for rule in firewall: subprocess.run(['iptables','-D',*rule],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        run([sys.executable,HERE/'report.py',out,'--output',out/'compare-tiers.md'])
    print(out)

if __name__=='__main__':
    if sys.argv[1]=='run': main(sys.argv[2])
    else: raise SystemExit('use run-tier.sh')
