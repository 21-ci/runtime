#!/usr/bin/env python3
"""Remove only recorded benchmark resources; never prune Docker or reset a cluster."""
import argparse,json,os,pathlib,shutil,signal,subprocess,sys,tarfile,tempfile,time
from support import Cluster
p=argparse.ArgumentParser();p.add_argument('tier',choices=['medium','big','small','small-cluster']);a=p.parse_args()
root=pathlib.Path(os.getenv('ROOT','/root/compare-tiers')).resolve()
stage=pathlib.Path(os.getenv('STAGE',str(root/'stage'))).resolve()
errors=[]
for run in sorted((root/a.tier).glob('*')):
    if not run.is_dir(): continue
    for target in sorted(run.glob('*-*')):
        if not target.is_dir(): continue
        journal=target/'services.jsonl'
        if journal.exists() and journal.stat().st_size:
            try: Cluster(os.environ['CLUSTER_CONFIG']).delete_owned(journal)
            except Exception as e: errors.append(f'cluster service cleanup: {e}');continue
        manifest=target/'process.json'
        if manifest.exists():
            owned=json.loads(manifest.read_text());pid=owned['pid'];proc=pathlib.Path(f'/proc/{pid}')
            try:
                fields=(proc/'stat').read_text().rsplit(')',1)[1].split()
                if fields[19]==owned['start_ticks'] and os.readlink(proc/'exe')==owned['exe']:
                    os.kill(pid,signal.SIGTERM)
                    # pidwait blocks only on our identity-checked PID.
                    with tempfile.NamedTemporaryFile(mode='w') as pidfile:
                        pidfile.write(str(pid)+'\n'); pidfile.flush()
                        result=subprocess.run(['timeout','20','pidwait','-F',pidfile.name])
                    if result.returncode: errors.append(f'owned process did not exit: {pid}')
            except FileNotFoundError: pass
        containers=target/'containers.json'
        if containers.exists():
            for name in json.loads(containers.read_text()):
                if not name.startswith(('tiers-ow-','tiers-pg-')): raise SystemExit('invalid owned container name')
                exists=subprocess.run(['docker','inspect',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0
                if exists:
                    result=subprocess.run(['docker','rm','-f','-v',name],stdout=subprocess.DEVNULL)
                    if result.returncode: errors.append('container removal failed: '+name)
        if errors: continue
        # Keep evidence JSON/logs, remove generated source/config and test databases.
        for child in target.iterdir():
            if child.suffix in ('.json','.jsonl','.log'): continue
            if child.is_symlink() or child.is_file() or child.is_socket(): child.unlink()
            elif child.is_dir(): shutil.rmtree(child)
    firewall=run/'firewall.json'
    if firewall.exists():
        for rule in json.loads(firewall.read_text()):
            if '--comment' not in rule or not rule[rule.index('--comment')+1].startswith('compare-tiers-'): raise SystemExit('unowned firewall rule')
            present=subprocess.run(['iptables','-C',*rule],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0
            if present and subprocess.run(['iptables','-D',*rule]).returncode: errors.append('firewall removal failed')
if errors: raise SystemExit('; '.join(errors))
if os.getenv('REMOVE_STAGE','1')=='1' and stage.exists():
    if stage==pathlib.Path('/') or not (stage/'versions.json').is_file() or not (stage/'SHA256SUMS').is_file(): raise SystemExit('refusing unrecognised stage directory')
    ownership=stage/'ownership.json'
    if ownership.exists():
        for image in json.loads(ownership.read_text()).get('installed_images',[]):
            exists=subprocess.run(['docker','image','inspect',image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0
            if exists:
                used=subprocess.check_output(['docker','ps','-a','-q','--filter','ancestor='+image],text=True).strip()
                if used: raise SystemExit('installed image is now shared; refusing removal: '+image)
                subprocess.run(['docker','image','rm',image],check=True,stdout=subprocess.DEVNULL)
    daemon=pathlib.Path('/opt/bench/dockerd.pid')
    if daemon.exists():
        pid=int(daemon.read_text())
        try: exe=pathlib.Path(os.readlink(f'/proc/{pid}/exe'))
        except FileNotFoundError: exe=None
        if exe==stage/'docker/dockerd':
            subprocess.run(['systemctl','stop','compare-tiers-docker.service'],check=True)
            subprocess.run(['systemctl','reset-failed','compare-tiers-docker.service'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    # Never remove binaries while another process still maps them.
    for proc in pathlib.Path('/proc').glob('[0-9]*'):
        try:
            if pathlib.Path(os.readlink(proc/'exe')).is_relative_to(stage): raise SystemExit('staged executable still active: '+proc.name)
        except (FileNotFoundError,PermissionError): pass
    archive=root/'installation-evidence';archive.mkdir(exist_ok=True)
    for name in ['versions.json','SHA256SUMS','ownership.json']:
        if (stage/name).exists(): shutil.copy2(stage/name,archive/name)
    shutil.rmtree(stage)
# Whole /opt/bench removal requires our installation marker and evidence exported elsewhere.
install=pathlib.Path('/opt/bench');marker=install/'.tiers-owned.json'
if os.getenv('REMOVE_INSTALL','0')=='1':
    if not marker.is_file(): raise SystemExit('refusing /opt/bench without ownership marker')
    destination=pathlib.Path(os.environ['EXPORT_RESULTS']).resolve()
    if destination.is_relative_to(install): raise SystemExit('export must be outside /opt/bench')
    destination.parent.mkdir(parents=True,exist_ok=True)
    with tarfile.open(destination,'w:gz') as archive: archive.add(root,arcname='compare-tiers-results')
    shutil.rmtree(install)
print(json.dumps({'tier':a.tier,'cleanup':'complete','stage_removed':not stage.exists(),'installation_removed':not install.exists() if os.getenv('REMOVE_INSTALL')=='1' else None}))
