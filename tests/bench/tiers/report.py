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
lines+=['','## Startup and calibration','','| Source | Target | Level | Startup ms | RSS MiB |','|---|---|---:|---:|---:|']
for root in a.inputs:
    if root.is_dir():
        for path in sorted(root.rglob('startup.json')):
            r=json.loads(path.read_text());lines.append(f'| {path} | {r["target"]} | {r["level"]} | {r["startup_ms"]:.2f} | {r["rss_bytes"]/1024**2:.2f} |')
lines+=['','## Missing evidence','','Creates: N/A where no counter is exposed; rt Prometheus snapshots retain available counters.','Fresh/reuse/cold counts and init p99: retained by class in each raw JSON/result row; classification uses server-timing, unavailable engines are no_timing.','Disk reports allocated bytes of owned target directories; Docker writable-layer/volume disk is not included and therefore OpenWorkers disk is incomplete.','No medium/big/small capacity or ranking claim is justified by a 3-second local dry run.','Small two-node cluster: no results unless explicitly exercised; do not infer from single-node results.','']
a.output.write_text('\n'.join(lines));print(a.output)
