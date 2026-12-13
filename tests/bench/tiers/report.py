#!/usr/bin/env python3
"""Aggregate only observed JSONL rows, retaining n/range and >15% spread flags."""
import argparse, collections, json, pathlib, statistics
p=argparse.ArgumentParser();p.add_argument('inputs',nargs='+',type=pathlib.Path);p.add_argument('--output',type=pathlib.Path,default=pathlib.Path('temp-review/compare-tiers.md'));a=p.parse_args()
rows=[]
for root in a.inputs:
    for path in ([root] if root.is_file() else sorted(root.rglob('results.jsonl'))):
        for i,line in enumerate(path.read_text().splitlines(),1):
            if line.strip():
                row=json.loads(line); row['source']=f'{path}:{i}';rows.append(row)
keys=['tier','target','case','level','mix','conc','mode']
groups=collections.defaultdict(list)
for row in rows: groups[tuple(row.get(k) for k in keys)].append(row)
profile={'rows':len(rows),'columns':sorted({k for r in rows for k in r}),'nulls':{k:sum(r.get(k) is None for r in rows) for k in sorted({k for r in rows for k in r})},'duplicate_run_keys':len(rows)-len({tuple(r.get(k) for k in keys+['rep','source']) for r in rows}),'units':{'latency':'ms','rss':'bytes','disk':'bytes','cpu':'percent of host; load CPU percent of one core'},'evidence_grade':'A (observed benchmark only; dry runs are pipeline evidence, not performance claims)'}
a.output.parent.mkdir(parents=True,exist_ok=True);a.output.with_suffix('.profile.json').write_text(json.dumps(profile,indent=2)+'\n')
lines=['# Three-tier comparison','','Observed results only. n is repetitions; range is min–max RPS. Spread >15% is flagged.','Standalone workerd/OpenWorkers CS is compute-only (no std:kv); rt CS includes KV. **Not an equivalent-work RPS comparison.**','Latency histogram resolution is log1p(ms)/1000 (approximately 0.1%); all outcomes enter percentiles.','Load CPU ≥90% of one core marks client_bound (single-process asyncio load client).','','| Tier | Target | Case | Level | Mix | c | Mode | n | RPS median [range] | Spread >15% | p50/p90/p99/p99.9 ms | Server CPU avg/peak % | RSS peak MiB | Disk MiB | Load CPU % | client_bound | Errors by code | Evidence / N/A |','|---|---|---|---:|---|---:|---|---:|---|---|---|---|---:|---:|---:|---|---|---|']
fmt=lambda v:'N/A' if v is None else f'{v:.2f}'
for key,rs in sorted(groups.items(),key=lambda x:str(x[0])):
    if 'na_reason' in rs[0]:
        lines.append('| '+' | '.join(str(x) if x is not None else '—' for x in key)+' | 0 | N/A | — | — | — | — | — | — | — | — | '+rs[0]['na_reason']+' |');continue
    def med(field):
        vals=[r[field] for r in rs if isinstance(r.get(field),(int,float))];return statistics.median(vals) if vals else None
    vals=[r['rps'] for r in rs if 'rps' in r]; median=statistics.median(vals) if vals else None
    spread=bool(vals and median and (max(vals)-min(vals))/median>.15)
    latency=[]
    for q in ['p50','p90','p99','p999']:
        ps=[r.get('all',{}).get(q) for r in rs];ps=[x for x in ps if x is not None];latency.append(fmt(statistics.median(ps) if ps else None))
    errors=collections.Counter()
    for r in rs: errors.update({k:v for k,v in r.get('status',{}).items() if not k.startswith('2')})
    peak=max((r.get('rss_peak_bytes') or 0 for r in rs),default=0)/1024**2
    disk=max((r.get('disk_bytes') or 0 for r in rs),default=0)/1024**2
    tail=[str(len(vals)),f'{fmt(median)} [{fmt(min(vals) if vals else None)}–{fmt(max(vals) if vals else None)}]','YES' if spread else 'no','/'.join(latency),fmt(med('server_cpu_avg_pct'))+'/'+fmt(max((r.get('server_cpu_peak_pct') or 0 for r in rs),default=0)),fmt(peak),fmt(disk),fmt(med('client_cpu_pct')),str(any(r.get('client_bound') for r in rs)),json.dumps(dict(errors)),'<br>'.join(r['source'] for r in rs)]
    lines.append('| '+' | '.join([str(x) if x is not None else '—' for x in key]+tail)+' |')
lines+=['','## Observed failure ceilings','','A stopped level is not a successful capacity measurement; unattempted higher levels and remaining data cases are unknown.','','| Tier | Target | Case | Level | Mix | c | p99 ms | Stop reason | Evidence |','|---|---|---|---:|---|---:|---:|---|---|']
for r in rows:
    if r.get('stop_reason'):
        lines.append('| '+' | '.join(str(v) for v in [r.get('tier'),r.get('target'),r.get('case'),r.get('level'),r.get('mix'),r.get('conc'),r.get('all',{}).get('p99'),r['stop_reason'],r['source']])+' |')
for root in a.inputs:
    if root.is_dir():
        for path in sorted(root.rglob('*-stopped.json')):
            r=json.loads(path.read_text())
            lines.append(f'| {path.parent.parent.name} | {path.name.removesuffix("-stopped.json")} | startup / remaining matrix | — | — | — | — | {r["reason"]} | {path} |')
lines+=['','## Startup and calibration','','| Source | Target | Level | Startup ms | RSS MiB |','|---|---|---:|---:|---:|']
for root in a.inputs:
    if root.is_dir():
        for path in sorted(root.rglob('startup.json')):
            r=json.loads(path.read_text());lines.append(f'| {path} | {r["target"]} | {r["level"]} | {fmt(r["startup_ms"])} | {fmt(r["rss_bytes"]/1024**2 if r["rss_bytes"] is not None else None)} |')
lines+=['','## Build identity','','| Source | Committed SHA | Binary SHA256 |','|---|---|---|']
for root in a.inputs:
    if root.is_dir():
        for path in sorted(root.rglob('build.json')):
            r=json.loads(path.read_text())
            lines.append(f'| {path} | {r["sha"]} | {r["binary_sha256"]} |')
lines+=['','## Creates and fresh/reuse classification','','Counts are summed across repetitions; latency values are medians of per-run class percentiles, not pooled percentiles.','Creates are Prometheus counter deltas; fresh/reuse are server-timing classifications (init threshold 0.5 ms), not interchangeable counts.','','| Tier | Target | Case | Level | Mix | c | Mode | n | Creates total | Fresh | Reuse | Cold disk | Cold scratch | Errors | No timing | Init p99 fresh/reuse ms | N/A reason / scope |','|---|---|---|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|']
for key,rs in sorted(groups.items(),key=lambda x:str(x[0])):
    if 'na_reason' in rs[0]: continue
    counts=collections.Counter()
    for r in rs:
        counts.update({name:c['count'] for name,c in r.get('classes',{}).items()})
    creates=[r.get('creates') for r in rs]
    complete=all(v is not None for v in creates)
    inits=[]
    for cls in ('hot_fresh','hot_reuse'):
        values=[r.get('classes',{}).get(cls,{}).get('init_p99') for r in rs]
        values=[v for v in values if v is not None]
        inits.append(fmt(statistics.median(values) if values else None))
    notes=sorted({r.get('creates_reason') or r.get('creates_scope','') for r in rs})
    tail=[str(len(rs)),str(sum(creates)) if complete else 'N/A',*[str(counts[name]) for name in ('hot_fresh','hot_reuse','cold_disk','cold_scratch','error','no_timing')],'/'.join(inits),'; '.join(notes)]
    lines.append('| '+' | '.join([str(v) if v is not None else '—' for v in key]+tail)+' |')
lines+=['','## Disk accounting','','| Tier | Target | Case | Level | Mix | c | Mode | Data peak MiB | Image footprint MiB (shared) | Scope |','|---|---|---|---:|---|---:|---|---:|---:|---|']
for key,rs in sorted(groups.items(),key=lambda x:str(x[0])):
    if 'na_reason' in rs[0]: continue
    data=[r['disk_bytes'] for r in rs if r.get('disk_bytes') is not None]
    images=[r['docker_image_bytes'] for r in rs if r.get('docker_image_bytes') is not None]
    tail=[fmt(max(data)/1024**2 if data else None),fmt(max(images)/1024**2 if images else None),'; '.join(sorted({r.get('disk_scope','legacy evidence: owned directories only') for r in rs}))]
    lines.append('| '+' | '.join([str(v) if v is not None else '—' for v in key]+tail)+' |')
lines+=['','## Missing evidence','','N/A creates are not zeros: missing/reset counters and legacy evidence retain their reason.','OpenWorkers disk includes owned Docker writable layers and allocated mounted volume bytes; shared image footprints are separate and deduplicated by image ID.','Cluster CPU/RSS/create counters and disk include pre-existing activity; no exclusivity is inferred.','No medium/big/small capacity or ranking claim is justified by a 3-second local dry run.','Two-node evidence exists only when small-cluster rows were actually collected.','']
a.output.write_text('\n'.join(lines));print(a.output)
