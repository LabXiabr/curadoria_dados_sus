#!/usr/bin/env python3
"""V4N: frozen SP V4L policy transport to GO AM; DEV, never homologation.
No fitting, threshold changes, new dependencies or production assignments.
All reserved references are used solely as exclusion keys; outputs aggregate.
"""
import os, argparse, contextlib, fcntl, hashlib, json, shutil, time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import suslabx_pid_v4m_expansao as m
l=m.l;k=m.k;j=m.j;h=m.h;g=m.g;f=m.f;e=m.e;b=m.b;d=m.d
pd=m.pd
need=m.need;sha=m.sha;log=m.log
M_PIN='10fd2a3cf16272d2548641db470ef55d60c8d4380df94ccdcf00f91fd4f4af56'
Z=('CAL','BRIDGE','LATE_CAL')
def plans(a):
    ps = {z: dict(a.plans[key+'_GO']) for z,key in zip(Z,('CAL','TEST','LATE'))}
    for p in ps.values():p['split']='CAL'
    return ps
def profile_paths(a,p):
    aps,tps,_,_=d.paths(a,p)
    for x in aps+tps:b.checked(a.v2,x)
    return aps,tps
def sidecars(a,p):
    # Never populate an earlier run; any missing cache is derived in V4N.
    key=(a.v4b/'.cep_secret').read_text();kh=hashlib.sha256(key.encode()).hexdigest()
    roots=[a.v4b/'sidecar',a.v4d/'private_test'/'sidecar',a.v4e/'private_test'/'sidecar']
    out=a.p/'sidecar';out.mkdir(exist_ok=True,mode=0o700)
    from collections import defaultdict
    cfg=e.loadj(a.v2/'manifest.json')['config'];raw=defaultdict(list)
    for sub,u,comp,rel,n,t in cfg['inputs']:
        if sub=='AM' and u=='GO':raw[str(comp)].append([str(Path(cfg['root'])/rel),n,t])
    ret={}
    for mm in sorted(set(b.months(p['anchor'])+b.months(p['target']))):
        for rr in roots+[out]:
            x=rr/f'GO_{mm}.parquet';mark=x.with_suffix('.json')
            if x.is_file() and mark.is_file():
                r=e.loadj(mark)
                need(r['fingerprint']['key_sha256']==kh and r['fingerprint']['code_sha256']==d.PIN['b'] and b.stat(x)[1]==r['size'],'GO CEP provenance')
                b.verify(r['fingerprint']['sources']);ret[mm]=x;break
        if mm not in ret:
            need(raw[mm],'missing pinned AM input '+mm)
            ret[mm],_=b.build_month(a,a.v2,'GO',mm,raw[mm],key,out)
    return ret
def exclusion(a,inv):
    arts={x[0]:x for x in inv['artifacts']}
    held=Path(inv['held']);reserved=[arts[str(held)],b.checked(a.v3,a.v3/'private'/'reserve'/'heldout.parquet')]
    for v in (a.v4d,a.v4e,a.v4f):
        q=v/'private_test'/'reserve.json';need(q.is_file(),'missing reservation marker '+str(q))
        x=e.loadj(q);reserved.extend(x['samples'] if 'samples' in x else [x['sample']])
    previous=[arts[p] for ps in inv['samples'].values() for p in ps]
    # V4M additional SP sample is not a reserve but must not become a GO DEV target.
    mdir=a.root/'pid_v4m_piloto_20261224'
    if mdir.is_dir():
        previous.extend(b.stat(x) for x in sorted((mdir/'private'/'samples').glob('*.parquet')))
    b.verify(reserved+previous)
    return reserved,previous
def sample(a,ps,reserved,previous):
    db=g.connect(a,a.output/'spill');out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    held=out/'held_union.parquet';rs=[Path(x[0]) for x in reserved]
    try:
        sql="SELECT DISTINCT ref FROM "+b.pq(rs)+" WHERE ref IS NOT NULL"
        if held.exists():
            ck=e.loadj(held.with_suffix('.json'));need(ck['manifest']==a.msha and ck['stat']==b.stat(held),'hold checkpoint')
        else:
            b.copy(db,held,sql);e.atomic(held.with_suffix('.json'),dict(manifest=a.msha,stat=b.stat(held)))
        db.execute('CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM '+b.pq([held]+[Path(x[0]) for x in previous])+' WHERE ref IS NOT NULL')
        ret={};rows=[]
        # Sample scarce contemporary groups first, but score CAL first.
        for z in reversed(a.scenarios):
            p=ps[z];_,tar,_,au=d.paths(a,p)
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS
            SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(au)} g USING(ref)
            WHERE g.ok AND {g.bucket('t.ref')} BETWEEN 65 AND 89
            AND NOT EXISTS(SELECT 1 FROM excluded x WHERE x.ref=t.ref)
            QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4n_episode:'||t.eid),t.eid)=1""")
            avail=int(db.execute('SELECT count(*) FROM elig').fetchone()[0]);n=min(avail,a.groups);paths=[]
            if n>=800:
                for i in range(0,n,a.chunk):
                    q=out/f'{z}_{i//a.chunk:03d}.parquet';mark=q.with_suffix('.json')
                    query=f"SELECT eid,ref FROM elig ORDER BY hash('v4n_go:'||ref),ref LIMIT {min(a.chunk,n-i)} OFFSET {i}"
                    if mark.exists():
                        r=e.loadj(mark);need(r['manifest']==a.msha and r['stat']==b.stat(q),'sample checkpoint')
                        need(db.execute(f'SELECT count(*) FROM (({query}) EXCEPT ALL SELECT * FROM {b.pq([q])})').fetchone()[0]==0,'sample changed')
                    else:b.copy(db,q,query);e.atomic(mark,dict(manifest=a.msha,stat=b.stat(q)))
                    paths.append(q)
                need(db.execute(f'SELECT count(*) FROM {b.pq(paths)} JOIN excluded USING(ref)').fetchone()[0]==0,'sample overlap')
                need(db.execute(f'SELECT count(*),count(DISTINCT ref) FROM {b.pq(paths)}').fetchone()==(n,n),'sample counts')
                db.execute(f'INSERT INTO excluded SELECT ref FROM {b.pq(paths)}')
            else:n=0
            ret[z]=paths;rows.append(dict(scenario=z,eligible=avail,selected=n,shards=len(paths),status='SELECTED' if n else 'INSUFFICIENT'))
            log('GO_NEW_SAMPLE',z,n,'/',avail)
        b.save_tsv(a.output/'amostragem.tsv',rows)
        return {z:ret[z] for z in a.scenarios if ret[z]},held
    finally:db.close()
def report(a,rr,status):
    # Reuse identical V4M metrics and prevalences, but mark geography explicitly.
    m_report(a,rr,status.replace('V4M','V4N'))
    p=a.output/'status.json';x=e.loadj(p);x['scope']='GO AM DEV / FROZEN SP V4L';x['warning']='Geographic DEV transfer on CNS-observed selected groups; no independent homologation, no real-data PID assignment, no threshold tuning. Prior versions may have exposed these groups.'
    x['plans']=a.go_plans;x['scenarios_planned']=a.scenarios
    e.atomic(p,x)
m_report=m.report
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output',type=Path);ap.add_argument('--groups',type=int,default=20000)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--scenarios',nargs='+',choices=Z,default=list(Z))
    ap.add_argument('--budget-min',type=int,default=240);ap.add_argument('--memory',default='22GB')
    ap.add_argument('--ml-threads',type=int,default=10);ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--inventory-only',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(m.__file__)==M_PIN and sha(f.__file__)==h.F_PIN and sha(g.__file__)==h.G_PIN and sha(h.__file__)==j.H_PIN and sha(j.__file__)==k.J_PIN and sha(k.__file__)==l.K_PIN and sha(l.__file__)==m.L_PIN,'code pins')
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:
        m.selftest()
        x=SimpleNamespace(plans={key+'_GO':{'uf':'GO','split':key,'target':key} for key in ('CAL','TEST','LATE')})
        p=plans(x);need(list(p)==list(Z) and all(v['split']=='CAL' and v['uf']=='GO' for v in p.values()),'GO DEV plan')
        log('SELFTEST_OK V4N: frozen GO DEV plans');return
    need(a.output and 800<=a.groups<=250000 and 5000<=a.chunk<=25000 and 1<=a.ml_threads<=10 and 1<=a.sql_threads<=2 and len(set(a.scenarios))==len(a.scenarios) and 1<=a.budget_min<=720,'args')
    a.root=Path('/dados/abertos/suslabx/state/identity')
    for key,name in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),('v4b','pid_v4b_dev_20261218'),('v4c','pid_v4c_dev_20261220'),('v4d','pid_v4d_20261220'),('v4e','pid_v4e_20261221'),('v4f','pid_v4f_20261221'),('v4g','pid_v4g_20261222'),('v4h','pid_v4h_20261223'),('v4j','pid_v4j_20261223'),('v4k','pid_v4k_20261223'),('v4l','pid_v4l_20261223')]:
        setattr(a,key,a.root/name)
    parents=[a.v4g,a.v4h,a.v4j,a.v4k,a.v4l]
    need(all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in parents+[a.v2,a.v3,a.v4b,a.v4c,a.v4d,a.v4e,a.v4f]),'new output required')
    a.start=time.monotonic();a.output.mkdir(exist_ok=True,parents=True,mode=0o700);a.p=a.output/'private';a.p.mkdir(exist_ok=True,mode=0o700)
    with contextlib.ExitStack() as stack:
        for p in parents+[a.output]:
            fd=stack.enter_context((p/'.lock').open('a' if p==a.output else 'rb'));fcntl.flock(fd,(fcntl.LOCK_EX if p==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        js,ks,pins=l.establish(a);ls=e.loadj(a.v4l/'status.json');lm=e.loadj(a.v4l/'manifest.json')
        need(lm['code']==m.L_PIN and lm['parents']==pins and ls['status']=='V4L_COMPLETE' and ls['production_assignments']==0 and not ls['test_consumed'],'L provenance')
        a.gg=SimpleNamespace(msha=a.gsha);a.ll=SimpleNamespace(msha=sha(a.v4l/'manifest.json'))
        a.feature_names=pd.read_csv(a.v4l/'atributos.tsv',sep='\t').name.tolist()
        pol=m.freeze(a,js,ks,ls)
        inv=e.loadj(a.v4g/'private'/'inventory.json');need(inv['manifest']==a.gsha,'inventory provenance')
        oldplans=g.setup(a);need(oldplans==e.loadj(a.v4g/'manifest.json')['plans'],'SP plan provenance')
        ps=plans(a);a.go_plans={z:ps[z] for z in a.scenarios}
        reserved,previous=exclusion(a,inv)
        sources=[b.checked(a.v2,x) for z in a.scenarios for paths in d.paths(a,ps[z]) for x in paths]
        fp=dict(code=sha(__file__),m=M_PIN,parents=pins,l=a.ll.msha,l_status=sha(a.v4l/'status.json'),
            inventory=sha(a.v4g/'private'/'inventory.json'),models=a.model_markers,policies=pol,feature_names=a.feature_names,
            groups=a.groups,chunk=a.chunk,scenarios=a.scenarios,plans=a.go_plans,reserved=reserved,previous=previous,
            sources=sources,memory=a.memory,sql_threads=a.sql_threads,ml_threads=a.ml_threads)
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==json.loads(json.dumps(fp)),'manifest changed')
        else:e.atomic(p,fp)
        a.msha=sha(p);b.connect=g.connect
        report(a,{},'V4N_PREPARED');samples,held=sample(a,ps,reserved,previous)
        if a.inventory_only or not samples:report(a,{},'V4N_INVENTORY' if a.inventory_only else 'V4N_INSUFFICIENT');return
        m.replay(a,pol,ks,ls)
        svd=m.load(a,'g','svd.joblib');dst=a.p/'svd.joblib'
        if not dst.exists():shutil.copyfile(m.model_path(a,'g','svd.joblib'),dst)
        need(sha(dst)==sha(m.model_path(a,'g','svd.joblib')),'SVD checksum')
        idx=e.loadj(a.v4g/'private'/'rank_index.json');need(idx['manifest']==a.gsha,'rank index');b.verify(idx['files'])
        with patch.object(f,'sidecars',side_effect=sidecars),patch.object(f,'profile_paths',side_effect=profile_paths),patch.object(m,'report',side_effect=report):
            rr,stop=m.evaluate(a,ps,([],[],{}),samples,held,pol,svd,idx)
        b.verify(sources+reserved+previous)
        report(a,rr,'V4N_BUDGET_STOP' if stop else 'V4N_COMPLETE')
if __name__=='__main__':main()
