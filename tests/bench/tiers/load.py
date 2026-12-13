#!/usr/bin/env python3
"""Bounded-memory HTTP/1 load client; all responses (including errors) enter latency histograms."""
import argparse, asyncio, collections, json, math, random, re, resource, time, urllib.parse
TIMING = re.compile(r'(queue|wait_runtime|init|exec);dur=([0-9.]+)')

def percentile(hist, p):
    n = sum(hist.values())
    if not n: return None
    at, total = math.ceil(n*p/100), 0
    for bucket, count in sorted(hist.items()):
        total += count
        if total >= at: return round(math.expm1(bucket / 1000), 3)

def hist_add(h, ms): h[round(math.log1p(ms)*1000)] += 1

async def main():
    p=argparse.ArgumentParser()
    for key, default, typ in [('host','127.0.0.1',str),('port',39080,int),('n',1,int),('conc',10,int),('secs',30,float),('timeout',6,float),('prefix','cs-',str),('path','',str),('mix','uniform',str),('mode','random',str)]:
        p.add_argument('--'+key, default=default, type=typ)
    p.add_argument('--endpoints',help='JSON array of HTTP invoke bases; lanes are spread across cluster nodes')
    a=p.parse_args()
    endpoints=json.loads(a.endpoints) if a.endpoints else [f'http://{a.host}:{a.port}']
    parsed=[urllib.parse.urlsplit(url) for url in endpoints]
    if not parsed or any(u.scheme!='http' or not u.hostname or u.path not in ('','/') for u in parsed):
        p.error('endpoints must be HTTP host:port bases')
    node_status={url:collections.Counter() for url in endpoints}
    if min(a.n,a.conc,a.secs)<=0: p.error('n, conc, secs must be positive')
    status=collections.Counter(); hist=collections.Counter(); classes={}; first=iter(range(a.n)); start=time.monotonic(); deadline=start+a.secs
    ru=resource.getrusage(resource.RUSAGE_SELF); cpu0=ru.ru_utime+ru.ru_stime
    async def worker(lane):
        conn=None; rng=random.Random(lane)
        endpoint=parsed[lane%len(parsed)]; host=endpoint.hostname; port=endpoint.port or 80
        endpoint_key=endpoints[lane%len(parsed)]
        while a.mode=='first' or time.monotonic()<deadline:
            if a.mode=='first':
                try: i=next(first)
                except StopIteration: break
            elif a.mix=='skewed' and a.n>1:
                hot=max(1,math.ceil(a.n*.02)); i=rng.randrange(hot) if rng.random()<.8 or hot==a.n else rng.randrange(hot,a.n)
            else: i=rng.randrange(a.n)
            path=a.path or f'/s/{a.prefix}{i}/'; t=time.perf_counter(); timing={}; code='unknown'
            try:
                async with asyncio.timeout(a.timeout):
                    if conn is None: conn=await asyncio.open_connection(host,port)
                    reader, writer=conn
                    writer.write(f'GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n'.encode()); await writer.drain()
                    lines=(await reader.readuntil(b'\r\n\r\n')).decode('latin1').split('\r\n'); code=lines[0].split()[1]
                    hdr=dict((k.lower().strip(),v.strip()) for line in lines[1:] if ':' in line for k,v in [line.split(':',1)])
                    timing=dict((k,float(v)) for k,v in TIMING.findall(hdr.get('server-timing','')))
                    if 'content-length' in hdr: await reader.readexactly(int(hdr['content-length']))
                    elif hdr.get('transfer-encoding','').lower()=='chunked':
                        while True:
                            size=int((await reader.readline()).split(b';')[0],16)
                            if not size:
                                while await reader.readline()!=b'\r\n': pass
                                break
                            await reader.readexactly(size+2)
                    else: raise ConnectionError('response without framing')
                    if hdr.get('connection','').lower()=='close': writer.close(); conn=None
            except Exception as e:
                code=type(e).__name__
                if conn: conn[1].close(); conn=None
            ms=(time.perf_counter()-t)*1000; hist_add(hist,ms); status[code]+=1; node_status[endpoint_key][code]+=1
            cls='error' if not code.startswith('2') else 'cold_scratch' if a.mode=='first' else 'no_timing' if 'init' not in timing else 'cold_disk' if timing.get('wait_runtime',0)>0 else 'hot_fresh' if timing['init']>=.5 else 'hot_reuse'
            c=classes.setdefault(cls,{'count':0,'hist':collections.Counter(),'init':collections.Counter()}); c['count']+=1; hist_add(c['hist'],ms)
            if 'init' in timing: hist_add(c['init'],timing['init'])
        if conn: conn[1].close()
    await asyncio.gather(*(worker(i) for i in range(a.conc)))
    wall=time.monotonic()-start; ru=resource.getrusage(resource.RUSAGE_SELF); cpu=100*(ru.ru_utime+ru.ru_stime-cpu0)/wall
    for c in classes.values():
        h=c.pop('hist'); init=c.pop('init'); c.update(p50=percentile(h,50),p99=percentile(h,99),init_p99=percentile(init,99))
    print(json.dumps(dict(requests=sum(status.values()),rps=sum(status.values())/wall,status=dict(status),all={k:percentile(hist,q) for k,q in [('p50',50),('p90',90),('p99',99),('p999',99.9)]},classes=classes,node_status=node_status,client_cpu_pct=cpu,client_bound=cpu>=90,wall_s=wall)))

if __name__=='__main__': asyncio.run(main())
