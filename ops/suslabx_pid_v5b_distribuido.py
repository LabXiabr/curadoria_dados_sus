#!/usr/bin/env python3
"""V5B split deployment: export only filtered V4D DEV features on bureta;
run the same longitudinal suite on pipeta without a lake or PostgreSQL.
No reserve tokens, raw AM, CNS/CPF fields, TEST blocks or production writes.
"""
import argparse
import contextlib
import fcntl
import gc
import hashlib
import importlib.metadata
import json
import os
import re
import sys
import time
import traceback
from pathlib import Path
from types import SimpleNamespace

import suslabx_pid_v5b_overnight as b

v=b.v
need=b.need
log=b.log
q=b.q
pq=b.pq
sha=b.sha
read=b.read
atomic=b.atomic
ROOT=b.ROOT
PARENT=b.D4
BUNDLE=Path('/var/tmp/erlen_v5b_dev_bundle_ferre')
WORK=Path('/var/tmp/erlen_v5b_pipeta_ferre')
UF=('GO','SP')
SCENARIOS=tuple(b.d.FIT+b.d.GATE+b.d.CAL)
TARGET=('eid','truth','known','n','unknown_reason','ncand','cids','probe_rank','cep_n','union_n','cep_target_n')
PACKAGES=('duckdb','numpy','pandas','scikit-learn','scipy','joblib','threadpoolctl')
def versions():
    return dict(python=f'{sys.version_info.major}.{sys.version_info.minor}',**{k:importlib.metadata.version(k) for k in PACKAGES})
def lock(stack,path,write):
    p=path/'.lock'
    if not write and not p.exists():return
    fd=stack.enter_context(p.open('a' if write else 'rb'))
    fcntl.flock(fd,(fcntl.LOCK_EX if write else fcntl.LOCK_SH)|fcntl.LOCK_NB)
def quote_col(x):
    need(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',x) is not None,'unsafe column')
    return '"'+x+'"'
def columns(xs,alias=''):
    return ','.join((alias+'.' if alias else '')+quote_col(x) for x in xs)
def check_path(root,name):
    p=root/name
    need(not Path(name).is_absolute() and p.resolve().is_relative_to(root.resolve()) and p.is_file()
         and not p.is_symlink() and p.stat().st_uid==os.getuid() and p.stat().st_mode&0o077==0,
         'invalid bundle path')
    return p
def bundle_verify(root):
    j=read(root/'bundle.json')
    need(j['scope']=='V4D_DEV_FILTERED_ONLY' and j['reserve_exported'] is False and j['test_consumed'] is False,
         'bundle scope')
    need(j['code']==sha(__file__) and j['v5b_code']==sha(b.__file__),'bundle code mismatch')
    need(j['versions']['duckdb']==versions()['duckdb'],'DuckDB version differs: retain exact bucket semantics')
    blocks={}
    stats=[]
    for uf in UF:
        need(set(j['blocks'][uf])==set(SCENARIOS),'scenario inventory')
        blocks[uf]={}
        for z in SCENARIOS:
            rec=j['blocks'][uf][z];paths=[]
            for kind in ('features','targets','v3'):
                f=rec[kind];p=check_path(root,f['name'])
                need(p.stat().st_size==f['size'] and sha(p)==f['sha256'],'bundle integrity')
                paths.append(str(p));stats.append(v.stat(p))
            blocks[uf][z]=[paths[0],paths[1],rec['base'],paths[2]]
    return j,dict(blocks=blocks,block_stats=stats,source_freeze_sha256=j['source_freeze_sha256'])
def prepare():
    need(os.uname().nodename.split('.')[0]=='bureta','export on bureta')
    root=b.safe_dir(BUNDLE)
    cache=b.safe_dir(root/'spill')
    a=SimpleNamespace(cache=cache,memory='6GB',deadline=time.monotonic()+45*60,min_free_gib=6,
                      max_rss_gib=12,max_cache_gib=64)
    with contextlib.ExitStack() as stack:
        lock(stack,root,True);lock(stack,PARENT,False)
        v3=ROOT/'med_traj_v3_go_sp_20261215';lock(stack,v3,False)
        freeze=read(PARENT/'freeze.json');v.verify(freeze['block_stats'])
        held=v3/'private/reserve/heldout.parquet';held0=v.stat(held)
        fingerprint=sha(PARENT/'freeze.json')
        if (root/'bundle.json').exists():
            j,_=bundle_verify(root)
            need(j['source_freeze_sha256']==fingerprint and j['source_holdout_stamp']==held0[1:],'existing bundle source changed')
            log('BUNDLE_REUSE',root);return
        # Exact source whitelist. Original frozen role assignment is preserved.
        result=dict(scope='V4D_DEV_FILTERED_ONLY',reserve_exported=False,test_consumed=False,
                    code=sha(__file__),v5b_code=sha(b.__file__),source_freeze_sha256=fingerprint,
                    source_holdout_stamp=held0[1:],versions=versions(),blocks={})
        db=b.con(a,threads=2,memory='6GB')
        try:
            db.execute('CREATE TEMP VIEW excluded AS SELECT ref FROM '+pq([held])).fetchall()
            db.execute('CREATE TEMP TABLE roles(truth VARCHAR,role VARCHAR,uf VARCHAR)').fetchall()
            def h(expr):return "hash('v4g_person_20261222:'||"+expr+")%100"
            def valid(expr):return f"regexp_full_match({expr},'[0-9a-f]{{64}}')"
            def exclusion(expr):return f'NOT EXISTS(SELECT 1 FROM excluded h WHERE h.ref={expr})'
            for uf in UF:
                result['blocks'][uf]={}
                for z in SCENARIOS:
                    b.guard(a)
                    fp,tp,base,v3p=freeze['blocks'][uf][z]
                    b.t.safe_features(list(base)+['v3_'+x for x in b.d.EXTRA])
                    folder=b.safe_dir(root/uf/z);tar=folder/'targets.parquet';feat=folder/'features.parquet';vp=folder/'v3.parquet'
                    db.execute(f"""CREATE OR REPLACE TEMP TABLE chosen AS SELECT {columns(TARGET,'t')}
                        FROM {pq([tp])} t WHERE {h('t.truth')}<90 AND {exclusion('t.truth')}""").fetchall()
                    n,bad,nu=db.execute(f'SELECT count(*),count(*) FILTER(WHERE NOT coalesce({valid("truth")} AND {valid("eid")},false)),count(DISTINCT eid) FROM chosen').fetchone()
                    need(n==nu and bad==0,'nonpseudonymous/duplicate target identifier')
                    db.execute(f'INSERT INTO roles SELECT DISTINCT truth,{q(b.d.ZROLES[z])},{q(uf)} FROM chosen').fetchall()
                    v.copy(db,tar,'SELECT * FROM chosen')
                    for src,dst,fs in ((fp,feat,('eid','ref','y',*base)),(v3p,vp,('eid','ref',*b.d.EXTRA))):
                        # Only eligible targets and reference bucket<90, with
                        # V3 independent reserve excluded at the source.
                        v.copy(db,dst,f"""SELECT {columns(fs,'f')} FROM {pq([src])} f
                          JOIN chosen c USING(eid)
                          WHERE {h('f.ref')}<90 AND {exclusion('f.ref')}""")
                        need(db.execute(f"""SELECT count(*) FROM {pq([dst])} f WHERE
                          NOT coalesce({valid('f.ref')} AND {valid('f.eid')},false)
                          OR {h('f.ref')}>=90 OR NOT ({exclusion('f.ref')})""").fetchone()[0]==0,'candidate reserve/identifier contract')
                    count=db.execute('SELECT count(*) FROM '+pq([feat])).fetchone()[0]
                    rec={'base':list(base),'target_groups':n,'candidate_pairs':count}
                    for k,p in [('features',feat),('targets',tar),('v3',vp)]:
                        rec[k]=dict(name=str(p.relative_to(root)),size=p.stat().st_size,sha256=sha(p))
                    result['blocks'][uf][z]=rec
                    log('DEV_EXPORT',uf,z,n,count)
            need(db.execute('SELECT count(*) FROM (SELECT uf,truth FROM roles GROUP BY uf,truth HAVING count(DISTINCT role)>1)').fetchone()[0]==0,'cross-role leakage in exported bundle')
        finally:db.close()
        v.verify(freeze['block_stats']);need(v.stat(held)==held0 and sha(PARENT/'freeze.json')==fingerprint,'source changed during export')
        atomic(root/'bundle.json',result)
        bundle_verify(root)
        log('BUNDLE_READY',root,sum(r[k]['size'] for u in result['blocks'].values() for r in u.values() for k in ('features','targets','v3')))

def worker(a):
    need(os.uname().nodename.split('.')[0]=='pipeta','worker on pipeta')
    root=b.safe_dir(BUNDLE);out=b.safe_dir(WORK);a.output=out;a.cache=b.safe_dir(out/'cache')
    a.start=time.monotonic();a.deadline=a.start+a.budget_min*60
    a.dev_bundle_verified=True
    with contextlib.ExitStack() as stack:
        lock(stack,root,False);lock(stack,out,True)
        bundle,local=bundle_verify(root)
        # Rebuild only the path manifest, never a reserve or a source database.
        d4=b.safe_dir(out/'private'/'bundle_index');b.D4=d4
        fp=d4/'freeze.json'
        if fp.exists():need(read(fp)==local,'relocated bundle changed')
        else:atomic(fp,local)
        conf=dict(code=sha(__file__),v5b_code=sha(b.__file__),bundle_sha256=sha(root/'bundle.json'),
                  source_freeze_sha256=bundle['source_freeze_sha256'],versions=versions(),
                  fit=a.fit_groups,gate=a.gate_groups,cal=a.cal_groups,trees=a.trees,ml_threads=a.ml_threads,
                  evaluation='EXPOSED_DEV_ONLY',production_assignments=0,test_consumed=False,independent_test_required=True)
        man=out/'manifest.json'
        if man.exists():need(read(man)==conf,'worker config/bundle changed; preserve existing run')
        else:atomic(man,conf)
        a.msha=sha(man)
        statuspath=out/'status.json';old=read(statuspath) if statuspath.exists() else {}
        phases=old.get('phases',{});end=a.deadline
        def update(state,active=None):
            atomic(statuspath,dict(status=state,active=active,phases=phases,scope='V4D_DEV_FILTERED_ONLY',
                input_sha256=conf['bundle_sha256'],elapsed_minutes=round((time.monotonic()-a.start)/60,2),
                production_assignments=0,test_consumed=False,independent_test_required=True))
        for uf in UF:
            name=uf+'_LONG';r=phases.setdefault(name,{})
            if r.get('status')=='COMPLETE_DEV':continue
            a.deadline=min(end,time.monotonic()+a.go_min*60) if uf=='GO' else end
            if time.monotonic()>=a.deadline:break
            r['status']='RUNNING';update('V5B_DEV_RUNNING',uf);log('PHASE_START',name)
            tm=time.monotonic()
            try:
                b.guard(a);b.long_phase(a,uf,r)
            except (b.Budget,b.t.BudgetStop) as ex:
                r.update(status='BUDGET_STOP',reason=str(ex));log('PHASE_BUDGET_STOP',name,str(ex))
            except Exception as ex:
                r.update(status='FAILED',error_type=type(ex).__name__);log('PHASE_FAILED',name,type(ex).__name__)
                traceback.print_exc()
            finally:
                r['minutes_this_run']=round((time.monotonic()-tm)/60,2)
                atomic(out/f'{uf}_long_status.json',r);update('V5B_DEV_RUNNING');gc.collect()
        v.verify(local['block_stats'])
        state='V5B_DEV_COMPLETE' if all(phases.get(u+'_LONG',{}).get('status')=='COMPLETE_DEV' for u in UF) else 'V5B_DEV_PARTIAL'
        update(state);log('V5B_FINAL',state)

def main():
    os.umask(0o077)
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('prepare','worker','pack','versions','self-test'))
    p.add_argument('--budget-min',type=int,default=600);p.add_argument('--go-min',type=int,default=220)
    p.add_argument('--fit-groups',type=int,default=10000);p.add_argument('--gate-groups',type=int,default=15000)
    p.add_argument('--cal-groups',type=int,default=20000);p.add_argument('--trees',type=int,default=160)
    p.add_argument('--ml-threads',type=int,default=8);p.add_argument('--memory',default='16GB')
    p.add_argument('--min-free-gib',type=float,default=5);p.add_argument('--max-rss-gib',type=float,default=24)
    p.add_argument('--max-cache-gib',type=int,default=64)
    p.add_argument('--archive',type=Path,default=Path.home()/'pid_v5b_pipeta_resultados_20261227.tar.gz')
    a=p.parse_args()
    if a.mode=='versions':print(json.dumps(versions(),sort_keys=True));return
    if a.mode=='self-test':b.selftest();return
    if a.mode=='prepare':prepare();return
    if a.mode=='pack':b.safe_dir(WORK);a.output=WORK;a.pack=a.archive;b.pack(a);return
    need(60<=a.budget_min<=900 and 30<=a.go_min<a.budget_min and 1<=a.ml_threads<=10
         and 1000<=min(a.fit_groups,a.gate_groups,a.cal_groups)
         and max(a.fit_groups,a.gate_groups,a.cal_groups)<=30000
         and 80<=a.trees<=256 and a.memory in ('12GB','16GB','18GB')
         and 5<=a.min_free_gib<=12 and 16<=a.max_rss_gib<=25 and 32<=a.max_cache_gib<=100,'resource caps')
    worker(a)

if __name__=='__main__':main()
