#!/usr/bin/env python3
"""SUSLabX: recompose local DBCs with Wine and the vectorized DBF staging converter.
Supports verified reuse of objects from the original strict runner; no object is rewritten.
No PostgreSQL writes, no FTP downloads, no Bronze publication or deletion.
Distinct local bytes are staged separately; names alone do not resolve provenance.
"""
from __future__ import annotations
import argparse, csv, datetime as dt, fcntl, hashlib, json, os, re, shutil
import subprocess, sys, tempfile, threading, time, signal
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from pathlib import Path

KEY = ('system','series','subsystem','uf','competencia','dbc')
PLAN = [*KEY,'prioridade','motivos','status','source','sha256','dbc_bytes','object','versions','mapping_count','detail','object_profile','converter','converter_sha256','reuse_origin']
RESULT = ['object','dbc','source','sha256','status','error','mapping_count','versions','system','series','subsystem','rows','dbc_bytes','dbf_bytes','csv_bytes','parquet_bytes','dbf_sha256','csv_sha256','parquet_sha256','encoding','language_driver','wine_seconds','convert_seconds','elapsed_seconds','artifact','log','pa_total','pa_grupo06','pa_ceaf','pa_onco','pa_proc_invalidos','pa_qtd_invalidas','pa_qc_status','object_profile','converter','converter_sha256','reuse_origin']
CONVERTER = Path(__file__).resolve().with_name('dbf-to-parquet-fast.py')
LEGACY_RUNNER = CONVERTER.with_name('run-dbc-recovery.py')
LEGACY_CONVERTER = CONVERTER.with_name('dbf-to-parquet-staging.py')

def sha(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()

def utc(): return dt.datetime.now(dt.timezone.utc).isoformat()

def write_json(p,obj):
    p.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')

def read_tsv(p):
    with p.open(encoding='utf-8',newline='') as f: return list(csv.DictReader(f,delimiter='\t'))

def write_tsv(p,fields,rows):
    with p.open('x',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields,delimiter='\t',lineterminator='\n',extrasaction='ignore')
        w.writeheader(); w.writerows(rows)

def cleanerr(e): return ' '.join(str(e).split())[-2000:]

def statkey(p):
    s=p.stat(); return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns

def plan(queue,raw,profile,include_abo,systems):
    # Resolve only candidates within Raw; stage every distinct content variant.
    rows=read_tsv(queue); cache={}; tasks={}; entries=[]; seen=set()
    for r in rows:
        k=tuple(r.get(s,'') for s in KEY)
        if k in seen: continue
        seen.add(k)
        if systems and k[0] not in systems: continue
        base={s:r.get(s,'') for s in [*KEY,'prioridade','motivos']}
        dbc=r['dbc'].lower()
        if not re.fullmatch(r'[a-z0-9][a-z0-9_.-]*\.dbc',dbc):
            entries.append(dict(base,status='NOME_INVALIDO')); continue
        if not include_abo and (dbc.startswith('abo') or r['subsystem'].upper()=='ABO'):
            entries.append(dict(base,status='ABO_ADIADO')); continue
        variants={}; rejected=[]
        for name in filter(None,r.get('candidatos_local','').split('|')):
            try:
                p=Path(name).resolve(strict=True)
                if not p.is_relative_to(raw) or not p.is_file() or p.name.lower()!=dbc:
                    raise ValueError('fora do Raw ou nome divergente')
                sk=statkey(p)
                if sk[2]<=0: raise ValueError('DBC sem bytes')
                h=cache.get(sk)
                if h is None:
                    h=sha(p)
                    if statkey(p)!=sk: raise ValueError('DBC alterado durante hash')
                    cache[sk]=h
                variants.setdefault(h,[]).append((p,sk))
            except Exception as e: rejected.append(cleanerr(e))
        if not variants:
            entries.append(dict(base,status='SEM_DBC_LOCAL' if not rejected else 'LOCAL_INVALIDO',detail='; '.join(rejected))); continue
        for h,paths in sorted(variants.items()):
            p,sk=sorted(paths,key=lambda x:str(x[0]))[0]
            obj=hashlib.sha256((dbc+'\0'+h+'\0'+profile).encode()).hexdigest()
            item=dict(base,status='PLANEJADO',source=str(p),sha256=h,dbc_bytes=sk[2],object=obj,versions=len(variants),detail='; '.join(rejected))
            entries.append(item)
            t=tasks.setdefault(obj,dict(item,keys=set(),paths=set(),versions=0))
            t['keys'].add(k); t['paths'].update(str(x[0]) for x in paths); t['versions']=max(t['versions'],len(variants))
    # Mark ambiguous attribution; successful conversion is not a publication gate.
    for r in entries:
        if r.get('object'): r['mapping_count']=len(tasks[r['object']]['keys'])
    for t in tasks.values():
        t['mapping_count']=len(t['keys']); t['keys']=sorted(t['keys']); t['paths']=sorted(t['paths'])
        if t['mapping_count']!=1: t.update(system='AMBIGUO',series='AMBIGUO',subsystem='AMBIGUO')
    rank={s:i for i,s in enumerate(('SIA','SIH','CNES','SIM','SINASC','SINAN','CIHA','CIH','PNI','RESP','SISCAN'))}
    ordered=sorted(tasks.values(),key=lambda x:(int(x['prioridade'] or 1),x['dbc']!='pams1409.dbc',rank.get(x['system'],99),x['system'],x['series'],x['subsystem'],x['dbc'],x['sha256']))
    return entries,ordered


def legacy_profile(run, state, cfg):
    run=run.resolve(strict=True)
    if not run.is_relative_to(state.resolve()) or run.parent!=state.resolve():
        raise ValueError('reuse-run must be a direct recovery state directory')
    m=json.loads((run/'methodology.json').read_text())
    expected=dict(cfg,runner_sha256=sha(LEGACY_RUNNER),converter_sha256=sha(LEGACY_CONVERTER))
    if any(m.get(k)!=v for k,v in expected.items()):
        raise ValueError('LEGACY_PROFILE_MISMATCH: keep original scripts, Wine, executable and encoding policy unchanged')
    profile=hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest()
    if m.get('profile')!=profile:
        raise ValueError('LEGACY_PROFILE_HASH_MISMATCH')
    return profile, expected['converter_sha256'], run.name


def assign_profiles(entries,tasks,objects,profile,conv_hash,legacy):
    # Prefer a completed new object; otherwise reuse an existing legacy object
    # with its ORIGINAL identity. No alias, copy or fabricated manifest.
    by_new={}
    for t in tasks:
        new=t['object']; obj=new
        t.update(object_profile=profile,converter='fast',converter_sha256=conv_hash,reuse_origin='')
        if not (objects/new[:2]/new).exists():
            for old,old_hash,origin in legacy:
                candidate=hashlib.sha256((t['dbc'].lower()+'\0'+t['sha256']+'\0'+old).encode()).hexdigest()
                if (objects/candidate[:2]/candidate).is_dir():
                    obj=candidate
                    t.update(object=obj,object_profile=old,converter='strict_v1',converter_sha256=old_hash,reuse_origin=origin)
                    break
        by_new[new]=t
    for e in entries:
        t=by_new.get(e.get('object'))
        if t:
            e.update({k:t[k] for k in ('object','object_profile','converter','converter_sha256','reuse_origin')})

def run_cmd(cmd,log,timeout,env=None,cwd=None):
    start=time.monotonic()
    with log.open('wb') as f:
        try:
            # A dedicated process group makes timeout cleanup include child processes.
            p=subprocess.Popen([str(x) for x in cmd],cwd=cwd,env=env,stdin=subprocess.DEVNULL,stdout=f,stderr=subprocess.STDOUT,start_new_session=True)
            try: rc=p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                import signal
                try: os.killpg(p.pid,signal.SIGTERM)
                except ProcessLookupError: pass
                try: p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    try: os.killpg(p.pid,signal.SIGKILL)
                    except ProcessLookupError: pass
                    p.wait()
                raise RuntimeError(f'TIMEOUT {timeout}s; log={log}')
        except Exception: raise
    return rc,round(time.monotonic()-start,6)

def prefix_env(p):
    env=os.environ.copy(); env.update(WINEPREFIX=str(p),WINEARCH='win32',WINEDEBUG='-all'); return env

def make_prefixes(base,root,jobs):
    if not (base/'system.reg').is_file() or '#arch=win32' not in (base/'system.reg').read_text(errors='replace')[:4096]:
        raise RuntimeError('Prefixo base win32 nao validado')
    # Wait for the source wineserver, do not kill it or copy an active registry.
    subprocess.run(['wineserver','-w'],env=prefix_env(base),timeout=90,check=True,stdin=subprocess.DEVNULL)
    root.mkdir(parents=True,exist_ok=True); result=[]
    for i in range(jobs):
        dst=root/f'worker-{i+1:02d}'
        if not dst.exists():
            tmp=Path(tempfile.mkdtemp(prefix='.clone-',dir=root)); dest=tmp/'prefix'
            try:
                shutil.copytree(base,dest,symlinks=True)
                os.rename(dest,dst)
            finally: shutil.rmtree(tmp)
        if not (dst/'system.reg').is_file() or '#arch=win32' not in (dst/'system.reg').read_text(errors='replace')[:4096]:
            raise RuntimeError(f'Prefixo worker invalido: {dst}')
        result.append(dst)
    return result

def cached(dest,t,profile):
    a=json.loads((dest/'artifact.json').read_text()); m=json.loads((dest/'manifest.json').read_text())
    p=dest/'data.parquet'
    if (a['object']!=t['object'] or a['profile']!=profile or a['sha256']!=t['sha256'] or
        a['status']!='STAGING_OK' or m['status']!='STAGING_OK' or m['dbc_sha256']!=t['sha256'] or
        m['encoding']!=a['encoding'] or m['rows']!=m['parquet_rows'] or
        m['dbf_sha256']!=a['dbf_sha256'] or m['csv_sha256']!=a['csv_sha256'] or
        m['parquet_bytes']!=a['parquet_bytes'] or
        sha(dest/'manifest.json')!=a['manifest_sha256'] or
        p.stat().st_size!=a['parquet_bytes'] or sha(p)!=a['parquet_sha256'] or
        a['parquet_sha256']!=m['parquet_sha256'] or a['rows']!=m['parquet_rows']):
        raise ValueError('CHECKPOINT_DIVERGENTE: preservar para revisao')
    return a

def pa_metrics(path,t):
    if not any(k[0]=='SIA' and k[1]=='200801_' and k[2]=='PA' for k in t['keys']):
        return {}
    try:
        import duckdb
        with duckdb.connect(config={'threads':'1','memory_limit':'2GiB'}) as con:
            r=con.execute("""
                WITH dados AS (
                    SELECT trim(pa_proc_id::VARCHAR) AS proc,
                           trim(pa_qtdapr::VARCHAR) AS qtd_raw,
                           try_cast(trim(pa_qtdapr::VARCHAR) AS HUGEINT) AS qtd
                    FROM read_parquet(?,hive_partitioning=false)
                ) SELECT coalesce(sum(qtd),0),
                         coalesce(sum(qtd) FILTER(WHERE proc LIKE '06%'),0),
                         coalesce(sum(qtd) FILTER(WHERE proc LIKE '0604%'),0),
                         coalesce(sum(qtd) FILTER(WHERE proc LIKE '0304%'),0),
                         count(*) FILTER(WHERE proc IS NULL OR NOT regexp_full_match(proc,'[0-9]{10}')),
                         count(*) FILTER(WHERE qtd IS NULL OR NOT regexp_full_match(qtd_raw,'-?[0-9]+'))
                FROM dados
            """,[str(path)]).fetchone()
        return dict(zip(('pa_total','pa_grupo06','pa_ceaf','pa_onco','pa_proc_invalidos','pa_qtd_invalidas','pa_qc_status'),(*r,'CANDIDATO_VALIDO' if r[-2:]==(0,0) else 'CAMPOS_INVALIDOS')))
    except Exception:
        return {'pa_qc_status':'ERRO_METRICAS_PA'}

def persist_validated(out,dest,a):
    """Publish on destination filesystem only after checking copied bytes."""
    if dest.exists():
        raise FileExistsError(f'Objeto ja existe: {dest}')
    dest.parent.mkdir(parents=True,exist_ok=True)
    if out.stat().st_dev == dest.parent.stat().st_dev:
        os.rename(out,dest)
        return
    expected={'data.parquet':a['parquet_sha256'],
              'manifest.json':a['manifest_sha256'],
              'artifact.json':sha(out/'artifact.json')}
    # A partial object is never visible under its final identity.
    partial=Path(tempfile.mkdtemp(prefix='.incoming-'+dest.name[:12]+'-',dir=dest.parent))
    try:
        for name,h in expected.items():
            target=partial/name
            shutil.copyfile(out/name,target)
            if sha(target)!=h:
                raise ValueError(f'COPIA_HDD_SHA256_DIVERGENTE {name}')
            with target.open('rb') as f: os.fsync(f.fileno())
        fd=os.open(partial,os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
        if dest.exists(): raise FileExistsError(f'Objeto ja existe: {dest}')
        os.rename(partial,dest)
        fd=os.open(dest.parent,os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        if partial.exists(): shutil.rmtree(partial)


def worker(t,prefix,args,profile,objects,work,logs,stop):
    result={k:t.get(k,'') for k in RESULT}; start=time.monotonic(); obj=t['object']; dest=objects/obj[:2]/obj
    logdir=logs/obj; logdir.mkdir(); result['log']=str(logdir)
    try:
        if stop.is_set(): raise RuntimeError('RESERVA_DISCO_OU_STOP')
        if dest.exists():
            a=cached(dest,t,t['object_profile']); result.update({k:a[k] for k in RESULT if k in a and k not in ('system','series','subsystem','mapping_count','versions','source','status','error','log','object_profile','converter','converter_sha256','reuse_origin')}); result.update(status='SKIP_OK',artifact=str(dest)); return result
        if t['object_profile']!=profile: raise RuntimeError('LEGACY_OBJECT_DISAPPEARED; preserve audit, replan without reuse')
        if shutil.disk_usage(work).free < args.min_work_free_gib*1024**3:
            stop.set(); raise RuntimeError('RESERVA_DISCO_WORK')
        if shutil.disk_usage(objects).free < args.min_free_gib*1024**3:
            stop.set(); raise RuntimeError('RESERVA_DISCO_LAKE')
        with tempfile.TemporaryDirectory(prefix=obj[:12]+'-',dir=work) as tmp:
            td=Path(tmp); src=Path(t['source']); dbc=td/src.name
            shutil.copyfile(src,dbc)
            if sha(dbc)!=t['sha256'] or dbc.stat().st_size!=t['dbc_bytes']: raise ValueError('DBC_LOCAL_ALTERADO')
            try:
                rc,ws=run_cmd(['wine',args.exe,dbc.name],logdir/'wine.log',args.wine_timeout,prefix_env(prefix),td)
                if rc: raise RuntimeError(f'WINE_RC={rc}')
            except Exception as e:
                # Kill only this worker's wineserver, never the source prefix.
                try: subprocess.run(['wineserver','-k'],env=prefix_env(prefix),timeout=30,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                except Exception: pass
                raise RuntimeError('WINE_FAILURE: '+cleanerr(e)) from e
            matches=[p for p in td.iterdir() if p.is_file() and p.name.lower()==dbc.stem.lower()+'.dbf']
            if len(matches)!=1 or not matches[0].stat().st_size: raise ValueError('DBF_AUSENTE_OU_AMBIGUO')
            dbf=matches[0]; dbf_bytes=dbf.stat().st_size; out=td/'converted'
            enc='ascii'; cs=0
            def convert(encoding):
                return run_cmd([sys.executable,CONVERTER,'--dbc',dbc,'--dbf',dbf,'--out',out,'--encoding',encoding],logdir/f'convert_{encoding}.log',args.convert_timeout,cwd=td)
            rc,sec=convert(enc); cs+=sec
            if rc and args.latin1_fallback:
                error=(logdir/'convert_ascii.log').read_text(errors='replace')
                if 'UnicodeDecodeError:' in error and "'ascii' codec" in error:
                    if out.exists(): shutil.rmtree(out)
                    enc='latin-1'; rc,sec=convert(enc); cs+=sec
            if rc: raise RuntimeError(f'CONVERSOR_RC={rc}; encoding={enc}')
            m=json.loads((out/'manifest.json').read_text()); pq=out/'data.parquet'; csvp=out/'source.csv'
            if (m['status']!='STAGING_OK' or m['encoding']!=enc or m['dbc_sha256']!=t['sha256'] or
                m['dbf_sha256']!=sha(dbf) or m['csv_sha256']!=sha(csvp) or m['parquet_sha256']!=sha(pq) or
                m['rows']!=m['parquet_rows'] or m['parquet_bytes']!=pq.stat().st_size):
                raise ValueError('MANIFESTO_CONVERSAO_DIVERGENTE')
            # The classical DBC header often mirrors DBF. Require count equality
            # when the converter identifies a classic header, otherwise stage
            # with an explicit missing-header-evidence flag.
            dbc_count=m.get('dbc_header_candidate_rows'); n=m['parquet_rows']
            if dbc_count is not None and dbc_count!=n: raise ValueError(f'DBC_DBF_CONTAGEM_DIVERGENTE {dbc_count} != {n}')
            result.update(status='STAGING_OK',rows=n,dbf_bytes=dbf_bytes,csv_bytes=csvp.stat().st_size,parquet_bytes=pq.stat().st_size,dbf_sha256=m['dbf_sha256'],csv_sha256=m['csv_sha256'],parquet_sha256=m['parquet_sha256'],encoding=enc,language_driver=m['language_driver'],wine_seconds=ws,convert_seconds=round(cs,6),artifact=str(dest))
            result.update(pa_metrics(pq,t))
            a=dict(result,profile=profile,created_utc=utc(),manifest_sha256=sha(out/'manifest.json'),dbc_header_count=dbc_count,dbc_header_count_status='MATCH' if dbc_count is not None else 'NOT_ESTABLISHED',encoding_status='ASCII' if enc=='ascii' else 'BYTE_PRESERVING_LATIN1_REVIEW',source_paths=t['paths'],candidate_keys=t['keys'],publication_status='STAGING_ONLY',ftp_currentness='NOT_VERIFIED',intermediates='temporary DBF/CSV removed; sizes and hashes retained')
            write_json(out/'artifact.json',a)
            # Keep only validated files. Scratch DBF/DBC/CSV are reproducible.
            csvp.unlink()
            if shutil.disk_usage(objects).free < args.min_free_gib*1024**3 + pq.stat().st_size:
                stop.set(); raise RuntimeError('RESERVA_DISCO_LAKE')
            persist_validated(out,dest,a)
            result['status']='STAGING_OK'
    except Exception as e:
        result.update(status='ERROR',error=cleanerr(e))
    finally: result['elapsed_seconds']=round(time.monotonic()-start,6)
    return result

def aggregate(results):
    grouped=defaultdict(Counter)
    for r in results:
        if r['status'] not in ('STAGING_OK','SKIP_OK'): continue
        # Ambiguous mappings and multiple byte variants are not valid paired
        # system-level samples; keep them in a separate category.
        k=(r['system'],r['series'],r['subsystem']) if r['mapping_count']==1 and r['versions']==1 else ('REVISAR','MULTIPLAS_ORIGENS_OU_VERSOES','REVISAR')
        c=grouped[k]; c['files']+=1; c['cached']+=r['status']=='SKIP_OK'; c['zero_rows']+=int(r['rows'])==0; c['encoding_review']+=r['encoding']!='ascii'
        for f in ('rows','dbc_bytes','dbf_bytes','csv_bytes','parquet_bytes'): c[f]+=int(r[f])
        for f in ('wine_seconds','convert_seconds'): c[f]+=float(r[f])
    fields=['system','series','subsystem','files','cached','zero_rows','encoding_review','rows','dbc_bytes','dbf_bytes','csv_bytes','parquet_bytes','wine_seconds','convert_seconds','factor_dbf_pq','factor_dbc_pq']
    out=[]
    for k,c in sorted(grouped.items()):
        d=dict(zip(fields,k)); d.update({f:round(c[f],6) for f in fields[3:-2]}); d.update(factor_dbf_pq=round(c['dbf_bytes']/c['parquet_bytes'],6),factor_dbc_pq=round(c['dbc_bytes']/c['parquet_bytes'],6)); out.append(d)
    return fields,out

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',type=Path,default=Path('/dados/abertos/suslabx')); ap.add_argument('--queue',type=Path,required=True)
    ap.add_argument('--exe',type=Path,default=Path.home()/'Downloads/Tab415/dbf2dbc.exe'); ap.add_argument('--prefix-base',type=Path,default=Path.home()/'.local/share/suslabx/wine-win32'); ap.add_argument('--prefix-root',type=Path,default=Path.home()/'.local/share/suslabx/recovery-workers')
    ap.add_argument('--jobs',type=int,default=4); ap.add_argument('--limit',type=int,default=0); ap.add_argument('--min-free-gib',type=int,default=500); ap.add_argument('--wine-timeout',type=int,default=1800); ap.add_argument('--convert-timeout',type=int,default=14400)
    ap.add_argument('--reuse-run',type=Path,action='append',default=[],help='Original strict-v1 run directory; verify and reuse committed objects'); ap.add_argument('--system',action='append'); ap.add_argument('--include-abo',action='store_true'); ap.add_argument('--latin1-fallback',action='store_true'); ap.add_argument('--executar',action='store_true'); ap.add_argument('--repo',type=Path); ap.add_argument('--git-commit',action='store_true')
    ap.add_argument('--work-root',type=Path,required=True,help='Scratch directory on local NVMe/SSD')
    ap.add_argument('--min-work-free-gib',type=int,default=100,help='Minimum free scratch space before each job (not a quota)')
    a=ap.parse_args()
    if min(a.jobs,a.min_free_gib,a.min_work_free_gib,a.wine_timeout,a.convert_timeout)<1 or a.limit<0: ap.error('limites invalidos')
    if a.git_commit and (not a.repo or not a.executar): ap.error('--git-commit exige --repo e --executar')
    lake=a.lake_root.resolve(); raw=(lake/'raw/dissemin/dbc').resolve(strict=True); state=lake/'state/dissemin/dbc_recovery'; state.mkdir(parents=True,exist_ok=True)
    a.exe=a.exe.resolve(strict=True); a.prefix_base=a.prefix_base.resolve(strict=True); a.prefix_root=a.prefix_root.resolve()
    if a.prefix_root==a.prefix_base or a.prefix_root.is_relative_to(a.prefix_base): ap.error('prefix-root deve ser independente do prefix-base')
    with (state/'recovery.lock').open('a') as lock:
        try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError: raise SystemExit('Outra recomposicao esta ativa')
        rid='run_'+dt.datetime.now().strftime('%Y%m%d_%H%M%S_%f'); run=state/rid; run.mkdir(); logs=run/'logs'; logs.mkdir()
        ver=subprocess.check_output(['wine','--version'],text=True).strip(); exe_hash=sha(a.exe); conv_hash=sha(CONVERTER)
        cfg=dict(exe_sha256=exe_hash,converter_sha256=conv_hash,runner_sha256=sha(Path(__file__)),wine_version=ver,latin1_fallback=a.latin1_fallback,format='classic-dbf-strings-v1')
        profile=hashlib.sha256(json.dumps(cfg,sort_keys=True).encode()).hexdigest()
        print('PLAN_START',run,flush=True)
        entries,tasks=plan(a.queue,raw,profile,a.include_abo,set(s.upper() for s in (a.system or [])))
        objects=lake/'staging/dbc_recovery/objects'
        legacy=[legacy_profile(r,state,cfg) for r in a.reuse_run]
        assign_profiles(entries,tasks,objects,profile,conv_hash,legacy)
        all_tasks=len(tasks); selected=tasks[:a.limit] if a.limit else tasks
        print('REUSE_CANDIDATES',sum(t['converter']=='strict_v1' for t in selected),flush=True)
        write_tsv(run/'plan.tsv',PLAN,entries)
        plan_counts=Counter(x['status'] for x in entries); print('PLAN_DONE',dict(plan_counts),'objetos',all_tasks,'selecionados',len(selected),flush=True)
        write_json(run/'methodology.json',dict(timestamp_utc=utc(),queue=str(a.queue),queue_sha256=sha(a.queue),profile=profile,**cfg,plan_counts=dict(plan_counts),all_objects=all_tasks,selected=len(selected),jobs=a.jobs,publication='STAGING_ONLY',ftp_currentness='NOT_VERIFIED',size_scope='logical file bytes, unique DBC objects; not paired with PostgreSQL; no cold cache guarantee',legacy_profiles=[dict(profile=p,converter_sha256=h,run=r) for p,h,r in legacy],timing_scope='cached rows retain original conversion timings; elapsed_seconds measures this execution'))
        if not a.executar: return 0
        if not selected: raise SystemExit('Nenhum DBC local selecionado')
        if shutil.disk_usage(lake).free<a.min_free_gib*1024**3: raise SystemExit('Reserva disco insuficiente')
        objects.mkdir(parents=True,exist_ok=True)
        work=a.work_root.resolve()
        if work.is_relative_to(lake) or lake.is_relative_to(work):
            raise SystemExit('WORK deve ser independente da raiz do lake')
        work.mkdir(parents=True,exist_ok=True)
        if work.stat().st_dev == objects.stat().st_dev:
            raise SystemExit('WORK e objetos estao no mesmo filesystem; selecione scratch NVMe/SSD')
        if shutil.disk_usage(work).free < a.min_work_free_gib*1024**3:
            raise SystemExit('Reserva scratch insuficiente')
        print('WORK',work,'free_gib',round(shutil.disk_usage(work).free/1024**3,2),'LAKE',objects,flush=True)
        meta=json.loads((run/'methodology.json').read_text())
        meta.update(scratch_separate_filesystem=True,min_work_free_gib=a.min_work_free_gib,min_lake_free_gib=a.min_free_gib,publication_transfer='copy final artifacts; SHA-256 check; atomic rename on destination')
        write_json(run/'methodology.json',meta)
        # Keep prefix clones on the fast local filesystem; each worker owns one.
        print('PREFIXOS_PREPARANDO',a.jobs,flush=True)
        prefixes=make_prefixes(a.prefix_base,a.prefix_root,a.jobs)
        print('PREFIXOS_OK',a.jobs,flush=True)
        stop=threading.Event(); results=[]; counts=Counter(); start=time.monotonic(); iterator=iter(selected)
        def request_stop(signum,frame):
            stop.set()  # signal handler must not reenter buffered stdout
        signal.signal(signal.SIGINT,request_stop); signal.signal(signal.SIGTERM,request_stop)
        tmp=state/f'.LATEST.{os.getpid()}'; tmp.write_text(str(run)+'\n'); os.replace(tmp,state/'LATEST')
        with (run/'results.tsv').open('x',encoding='utf-8',newline='') as f, ThreadPoolExecutor(max_workers=a.jobs) as ex:
            w=csv.DictWriter(f,fieldnames=RESULT,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader(); f.flush()
            futures={}; consecutive_wine=0
            def submit(prefix):
                if stop.is_set(): return
                t=next(iterator,None)
                if t is not None: futures[ex.submit(worker,t,prefix,a,profile,objects,work,logs,stop)]=prefix
            for prefix in prefixes: submit(prefix)
            while futures:
                done,_=wait(futures,return_when=FIRST_COMPLETED)
                for future in done:
                    prefix=futures.pop(future); r=future.result(); results.append(r); counts[r['status']]+=1; w.writerow(r); f.flush(); os.fsync(f.fileno())
                    print(f"[{len(results)}/{len(selected)}] {r['status']} {r['system']} {r['dbc']} rows={r['rows']} encoding={r['encoding']} {r['error']}",flush=True)
                    consecutive_wine=consecutive_wine+1 if r['error'].startswith('WINE_FAILURE:') else 0
                    if consecutive_wine>=8:
                        stop.set(); print('STOP: oito falhas Wine consecutivas; verificar prefixos e logs',flush=True)
                    submit(prefix)
        fields,agg=aggregate(results); write_tsv(run/'volume_subsistema.tsv',fields,agg)
        by_converter=[]
        for converter in sorted({r['converter'] for r in results}):
            _,rr=aggregate([r for r in results if r['converter']==converter]); by_converter.extend(dict(converter=converter,**x) for x in rr)
        write_tsv(run/'volume_converter.tsv',['converter',*fields],by_converter)
        good=[r for r in results if r['status'] in ('STAGING_OK','SKIP_OK')]
        # Per-DBC PA metrics: never sum alternative local versions or claim a UF-month match.
        by_obj={r['object']:r for r in good}
        pa_fields=[*KEY,'object','source','sha256','versions','mapping_count','pa_total','pa_grupo06','pa_ceaf','pa_onco','pa_proc_invalidos','pa_qtd_invalidas','pa_qc_status']
        pa_rows=[]
        for e in entries:
            r=by_obj.get(e.get('object',''))
            if r and e['system']=='SIA' and e['series']=='200801_' and e['subsystem']=='PA':
                pa_rows.append({**r,**{k:e[k] for k in KEY},'source':e['source']})
        write_tsv(run/'pa_metricas_por_dbc.tsv',pa_fields,pa_rows)
        errors=Counter((r['system'],r['series'],r['subsystem'],r['error'].split(':',1)[0].split(';',1)[0].split('=',1)[0]) for r in results if r['status']=='ERROR')
        write_tsv(run/'erros_resumo.tsv',['system','series','subsystem','error_type','n'],[dict(zip(('system','series','subsystem','error_type','n'),(*k,v))) for k,v in sorted(errors.items())])
        summary=dict(objects=all_tasks,selected=len(selected),processed=len(results),status=dict(counts),unprocessed=len(selected)-len(results),plan_counts=dict(plan_counts),zero_rows=sum(int(r['rows'])==0 for r in good),encoding_review=sum(r['encoding']!='ascii' for r in good),rows=sum(int(r['rows']) for r in good),elapsed_seconds=round(time.monotonic()-start,6),bytes={k:sum(int(r[k]) for r in good) for k in ('dbc_bytes','dbf_bytes','csv_bytes','parquet_bytes')},publication='STAGING_ONLY',complete_local_selection=len(results)==len(selected) and counts['ERROR']==0,limited=bool(a.limit),ftp_currentness='NOT_VERIFIED')
        summary['by_converter']={c:dict(Counter(r['status'] for r in results if r['converter']==c)) for c in sorted({r['converter'] for r in results})}
        write_json(run/'summary.json',summary)
        if a.repo:
            repo=a.repo.resolve(); report=repo/'research/dbc_parquet'/rid; report.mkdir(parents=True)
            # Publish aggregate data only, never DBC/DBF/CSV/Parquet or paths.
            metadata=json.loads((run/'methodology.json').read_text()); metadata.pop('queue',None); write_json(report/'methodology.json',metadata)
            shutil.copy2(run/'summary.json',report/'summary.json'); shutil.copy2(run/'volume_subsistema.tsv',report/'volume_subsistema.tsv'); shutil.copy2(run/'volume_converter.tsv',report/'volume_converter.tsv')
            if a.git_commit:
                paths=[str(p.resolve().relative_to(repo)) for p in (Path(__file__),CONVERTER,LEGACY_RUNNER,LEGACY_CONVERTER,report)]
                subprocess.run(['git','-C',str(repo),'add','--',*paths],check=True)
                subprocess.run(['git','-C',str(repo),'-c','user.name=ferrebioinfo','-c','user.email=24607303+ferrebioinfo@users.noreply.github.com','commit','--only','-m','research: record DBC Wine to Parquet recovery','--',*paths],check=True)
        print('RECOVERY_DONE',json.dumps(summary), 'RUN',run,flush=True)
        return 0 if summary['complete_local_selection'] else 10

if __name__=='__main__': raise SystemExit(main())
