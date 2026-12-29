#!/usr/bin/env python3
"""V4I: frozen V4H policy, strictly new prospective SP AM validation.
No retraining, no PID assignment. Uses locally available PA/AM competencies after
202608; existing V2 monthly data for 36-month rolling historical anchor.
Preserves strict previous exclusion of all observed candidate/target tokens.
If no adequate prospective sample, reports a separate target-only inventory
of the V4G reserve, never evaluates it or treats it as independent TEST.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,fcntl,json,hashlib,gc,time,shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np,pandas as pd,duckdb
from threadpoolctl import threadpool_limits
import suslabx_pid_v4h_cache as h
g=h.g;f=h.f;e=h.e;d=f.d;b=f.b;v=f.v
need=f.need;sha=v.sha;st=f.st;log=f.log
H_PIN='0b59de2ca5fa04480be5e02baaa09ec30988b4fc2676620c36fc8c615e296861'
G_PIN=h.G_PIN
ORIG=b.connect
def connect(a,folder):
    c=ORIG(a,folder);c.execute(f'SET threads={a.sql_threads}').fetchall();return c
def checked_new(a,p):
    j=e.loadj(p.parent/'done.json');need(j['fingerprint']['manifest']==a.msha and st(p)[1:]==j['files'][p.name],'new artifact invalid')
    b.verify(j['fingerprint']['sources']);return st(p)
def checkpoint(a,out,filename,sources,tag,fn):
    out.mkdir(parents=True,exist_ok=True,mode=0o700);fp={'manifest':a.msha,'sources':sources,'tag':tag};p=out/filename
    if d.artifact(out,[filename],fp):return p
    log('BUILD',tag);threads=a.sql_threads
    if (out/'native_tmp').is_dir():shutil.rmtree(out/'native_tmp')
    try:
        for attempt in range(2):
            try:
                c=connect(a,out/'spill')
                try:res=fn(c,out)
                finally:c.close()
                need(p.is_file(),'output absent');b.verify(sources);d.finish(out,[filename],fp,result=res);break
            except duckdb.OutOfMemoryException:
                if attempt or threads==1:raise
                a.sql_threads=1;log('RETRY_SQL_1',tag)
                if p.exists():p.unlink()
                # native_month cleans its own temporary files
                gc.collect()
    finally:a.sql_threads=threads
    return p
def frozen(a):
    j=e.loadj(a.v4h/'status.json');need(j['status']=='V4H_COMPLETE' and j['winner']['pass'] and j['production_assignments']==0,'V4H not eligible')
    hm=e.loadj(a.v4h/'manifest.json');need(hm['code']==H_PIN,'V4H code pin')
    need(hm['v4g_manifest']==sha(a.v4g/'manifest.json') and hm['v4g_status']==sha(a.v4g/'status.json'),'V4H source changed')
    need(e.loadj(a.v4g/'manifest.json')['code']==G_PIN,'V4G code pin')
    p=j['winner']['policy'];ps=p if isinstance(p,list) else [p]
    # Frozen winner from V4H is RF+HGB, no latent or cross-ranker votes.
    need(all(x['config'] in ('SVD_ALL_RF','SVD_ALL_HGB') and x['gate'] in f.GATES and x['vote_min']==0
          and x['scope']=='RECENT' and x['subset']=='ALL' for x in ps),'unsupported frozen winner')
    paths=[a.v4g/'private'/'svd.joblib',a.v4g/'private'/'rank_index.json']
    for n in sorted({x['config'] for x in ps}):
        paths += [a.v4g/'private'/f'rank_{n}.joblib',a.v4g/'private'/f'gate_{n}.joblib']
    pins={str(x):sha(x) for x in paths}
    freeze={'policy':ps,'models':pins,'v4h_status':sha(a.v4h/'status.json'),'v4h_manifest':sha(a.v4h/'manifest.json'),
            'v4g_manifest':sha(a.v4g/'manifest.json'),'source_code':sha(__file__),'cut':202608,
            'acceptance':'V4E grouped Wilson95 lower >=.99, precision >=.99, >=400 accepted and unknown groups, unknown upper<=.01, projected PPV >=.99 at 5%,10%,20%',
            'no_refit':True,'production_assignments':0}
    dest=a.output/'freeze.json'
    if dest.exists():need(e.loadj(dest)==freeze,'freeze changed')
    else:e.atomic(dest,freeze)
    return freeze
def prior_exposure(a):
    old=e.loadj(a.v4d/'freeze.json');b.verify(old['block_stats'])
    target=[];reserve=a.v3/'private'/'reserve'
    target += [reserve/'seen.parquet',reserve/'heldout.parquet']
    for u in b.UFS:
        for z in ('FIT_A','FIT_B','FIT_C','GATE','CAL'):
            target.append(a.v3/'private'/f'sample_{z}_{u}'/'targets.parquet')
    for run in (a.v4d,a.v4e,a.v4f):
        j=e.loadj(run/'private_test'/'reserve.json')
        ss=j.get('samples',[j['sample']] if 'sample' in j else [])
        need(bool(ss),'missing old reserve');b.verify(ss);target += [Path(x[0]) for x in ss]
    inv=e.loadj(a.v4g/'private'/'inventory.json');need(inv['manifest']==sha(a.v4g/'manifest.json'),'V4G inventory')
    b.verify(inv['artifacts']);b.verify(inv['sources'])
    target += [Path(x) for vs in inv['samples'].values() for x in vs]
    target=list(dict.fromkeys(target))
    strict=e.exposed_sources(a,old)+target
    for run in (a.v4e,a.v4f):strict+=sorted((run/'private_test').glob('*/v4/features.parquet'))
    blocks=a.v4g/'private'/'pairs';features=sorted(blocks.glob('*/v4/features.parquet'));pairs=sorted(blocks.glob('*/v3/pairs.parquet'))
    need(len(features)==len(pairs)==sum(len(x) for x in inv['samples'].values()),'incomplete V4G blocks')
    for p in features+pairs:
        j=e.loadj(p.parent/'done.json');need(st(p)[1:]==j['files'][p.name],'previous block changed');b.verify(j['fingerprint']['sources'])
    strict+=features+pairs
    return list(dict.fromkeys(strict)),target,Path(inv['held'])
def alt_inventory(a,target,held):
    # No model evaluation or sample export: counts only. Prior candidate
    # appearances are permitted here, so NOT the strict test.
    dest=a.output/'reserva_target_only.json'
    if dest.exists():return e.loadj(dest)
    pl=e.test_protocol(e.loadj(a.v3/'manifest.json')['config']['plans'],'SP')['LATE']['RECENT']
    anc=b.episodes(a.v2,pl['anchor'],'SP');tar=b.episodes(a.v2,pl['target'],'SP')
    aa=b.audits(a.v2,pl['anchor']);ta=b.audits(a.v2,pl['target'])
    src=[b.checked(a.v2,x) for x in anc+tar+aa+ta]+[st(x) for x in target+[held]]
    db=connect(a,a.output/'spill')
    try:
        db.execute('CREATE TEMP TABLE previous_target AS SELECT DISTINCT ref FROM '+b.pq(target)+' WHERE ref IS NOT NULL')
        db.execute(f"""CREATE TEMP TABLE fresh_target AS SELECT DISTINCT x.ref
             FROM {b.pq(tar)} x JOIN {b.pq(ta)} g USING(ref)
             JOIN {b.pq([held])} h USING(ref) WHERE g.ok
             AND NOT EXISTS(SELECT 1 FROM previous_target p WHERE p.ref=x.ref)""")
        n=db.execute('SELECT count(*) FROM fresh_target').fetchone()[0]
        k=db.execute(f"""SELECT count(DISTINCT t.ref) FROM fresh_target t JOIN {b.pq(anc)} a USING(ref)
                  JOIN {b.pq(aa)} g USING(ref) WHERE g.ok AND hash('v3_open:'||t.ref)%5<>0""").fetchone()[0]
        b.verify(src);r={'groups':int(n),'known_possible':int(k),'unknown_possible':int(n-k),
             'strict_independent':False,'evaluated':False,
             'warning':'Never prior supervised target and excluded from V4G development; earlier candidate-only exposure permitted. Not the strict homologation.'}
        e.atomic(dest,r);log('ALTERNATIVE_RESERVE',r);return r
    finally:db.close()
def discover(a):
    cfg=e.loadj(a.v2/'manifest.json')['config'];root=Path(cfg['root'])
    roots=[Path(a.input_root)] if a.input_root else [root,a.lake/'bronze'/'sia'/'200801_',a.lake/'bronze'/'200801_']
    roots=list(dict.fromkeys(x.resolve() for x in roots if x.is_dir()))
    lo=v.mi(202609);hi=v.mi(a.to_comp);best=[];best_inv=None;bestroot=None;rows=[]
    for rt in roots:
        inv=v.native_inventory(rt,lo,hi);months=[]
        for m in range(lo,hi+1):
            ok=all(inv.get((sub,u,m)) for u in b.UFS for sub in ('PA','AM'))
            rows.append(dict(root=str(rt),competencia=v.ym(m),sp_pa=len(inv.get(('PA','SP',m),[])),sp_am=len(inv.get(('AM','SP',m),[])),
                 go_pa=len(inv.get(('PA','GO',m),[])),go_am=len(inv.get(('AM','GO',m),[])),both_present=bool(ok)))
            if ok and m==lo+len(months):months.append(m)
        if len(months)>len(best):best=months;best_inv=inv;bestroot=rt
    if rows:b.save_tsv(a.output/'inventario.tsv',rows)
    return bestroot,best,best_inv
def raw_months(a,inv,months):
    out={u:[] for u in b.UFS};side={};priv=a.output/'private'
    key=(a.v4b/'.cep_secret').read_text()
    for m in months:
        for u in b.UFS:
            src=[list(x) for sub in ('PA',*sorted(v.APACS)) for x in inv.get((sub,u,m),[])]
            pp=checkpoint(a,priv/f'mes_{u}_{v.ym(m)}','mensal.parquet',src,f'{u}_{v.ym(m)}',
                      lambda c,t,u=u,m=m:v.native_month(c,t,u,m,inv))
            out[u].append(pp)
            if u=='SP':
                # Existing V4B CEP key; never export the salt or CEP values.
                am=inv[('AM',u,m)];cp=priv/f'cep_{u}_{v.ym(m)}';ss=[st(pp)]+[list(x) for x in am]
                def build_cep(c,t,m=m,pp=pp,am=am):
                    raw=[x[0] for x in am]
                    cols=[{r[0].lower() for r in c.execute('DESCRIBE SELECT * FROM '+b.pq([x])).fetchall()} for x in raw]
                    need(all({'ap_cmp','ap_autoriz'}<=x for x in cols),'CEP required keys absent')
                    sql=b.cep_sql('SP',v.ym(m),raw,pp,key) if all('ap_ceppcn' in x for x in cols) else "SELECT NULL::VARCHAR eid,NULL::INTEGER m,NULL::VARCHAR cep WHERE false"
                    b.copy(c,t/'cep.parquet',sql);return {'ok':True}
                side[v.ym(m)]=checkpoint(a,cp,'cep.parquet',ss,'CEP_'+v.ym(m),build_cep)
    return out,side
def ep_period(a,monthly,period,target=False):
    eps={u:[] for u in b.UFS};priv=a.output/'private'
    for u in b.UFS:
        files=monthly[u];src=[st(x) for x in files]
        for j in range(v.EP_SHARDS):
            first=None;ss=list(src)
            if target:
                old=a.v2/'private'/f'timeline_{u}_{j:02d}'/'first.parquet';b.checked(a.v2,old)
                # Exclude any authorization already present <= 202608.
                # Only earlier timeline is used; new groups start after cut.
                first=checkpoint(a,priv/f'first_{u}_{j:02d}','first.parquet',ss+[st(old)],f'first_{u}_{j}',
                    lambda c,t,j=j,old=old,files=files:{'n':v.export(c,t/'first.parquet',f"""SELECT auth,min(first_month)::INTEGER first_month
                        FROM (SELECT auth,first_month FROM {b.pq([old])}
                        UNION ALL SELECT auth,min(m) first_month FROM {b.pq(files)} WHERE hash(auth)%{v.EP_SHARDS}={j} GROUP BY auth)
                        GROUP BY auth""")})
                ss += [st(first)]
            dest=priv/f'ep_{period}_{u}_{j:02d}'
            pp=checkpoint(a,dest,'episodios.parquet',ss,f'ep_{period}_{u}_{j}',
                       lambda c,t,u=u,j=j,files=files,first=first:v.episodes(c,t,u,files,j,first,v.mi(202609) if target else None))
            eps[u].append(pp)
    allf=eps['GO']+eps['SP'];ss=[st(x) for x in allf];au=[]
    for j in range(v.AUDIT_SHARDS):
        au.append(checkpoint(a,priv/f'audit_{period}_{j:02d}','auditoria.parquet',ss,f'audit_{period}_{j}',
                             lambda c,t,j=j:v.audit(c,t,allf,j)))
    return eps,au
def reserve(a,strict,eps,au):
    priv=a.output/'private';p=priv/'prospective_sample.parquet';mark=priv/'prospective_reserve.json'
    ss=[st(x) for x in strict+eps['SP']+au];fp={'manifest':a.msha,'sources':ss,'cap':a.test_groups}
    if mark.exists():
        j=e.loadj(mark);need(j['fingerprint']==fp and j['sample']==st(p),'sample changed');return j
    c=connect(a,a.output/'spill')
    try:
        c.execute('CREATE TEMP TABLE exposed AS SELECT DISTINCT ref FROM '+b.pq(strict)+' WHERE ref IS NOT NULL')
        query=f"""SELECT x.eid,x.ref FROM {b.pq(eps['SP'])} x JOIN {b.pq(au)} g USING(ref)
             WHERE g.ok AND NOT EXISTS(SELECT 1 FROM exposed z WHERE z.ref=x.ref)
             QUALIFY row_number() OVER(PARTITION BY x.ref ORDER BY hash('v4i_ep:'||x.eid),x.eid)=1"""
        c.execute('CREATE TEMP TABLE elig AS '+query)
        n=c.execute('SELECT count(*) FROM elig').fetchone()[0]
        total=c.execute(f"SELECT count(DISTINCT x.ref) FROM {b.pq(eps['SP'])} x JOIN {b.pq(au)} g USING(ref) WHERE g.ok").fetchone()[0]
        b.copy(c,p,f"SELECT eid,ref FROM elig ORDER BY hash('v4i_fresh:'||ref),ref LIMIT {a.test_groups}")
        cnt=c.execute(f'SELECT count(*),count(DISTINCT ref) FROM {b.pq([p])}').fetchone()
        need(cnt[0]==cnt[1] and c.execute('SELECT count(*) FROM '+b.pq([p])+' JOIN exposed USING(ref)').fetchone()[0]==0,'fresh test overlap')
        b.verify(ss);r={'fingerprint':fp,'sample':st(p),'eligible_strict':int(n),'total_labelled':int(total),'groups':int(cnt[0])}
        e.atomic(mark,r);log('PROSPECTIVE_RESERVED',n,cnt[0],total);return r
    finally:c.close()
def known_count(a,rs,anc,aa):
    c=connect(a,a.output/'spill')
    try:
        k=c.execute(f"""SELECT count(DISTINCT s.ref) FROM {b.pq([Path(rs['sample'][0])])} s
         JOIN {b.pq(anc['SP'])} a USING(ref) JOIN {b.pq(aa)} g USING(ref)
         WHERE g.ok AND hash('v3_open:'||s.ref)%5<>0""").fetchone()[0]
        return int(k)
    finally:c.close()
def run_test(a,freeze,rs,pl,anc,aa,tar,ta,side,held):
    # No model fits, rule changes, or alternative selections.
    gsha=freeze['v4g_manifest'];src=SimpleNamespace(msha=gsha)
    for p,digest in freeze['models'].items():need(sha(p)==digest,'frozen model changed')
    idx=e.loadj(a.v4g/'private'/'rank_index.json');cols=idx['cols'];need(idx['selection']['SVD']['ALL']==list(range(len(cols))),'unexpected rank subset')
    svd=g.cached(src,a.v4g/'private'/'svd.joblib');need(svd is not None,'missing SVD')
    base=a.output/'private';dst=base/'svd.joblib'
    if not dst.exists():shutil.copyfile(a.v4g/'private'/'svd.joblib',dst)
    need(sha(dst)==freeze['models'][str(a.v4g/'private'/'svd.joblib')],'SVD copy changed')
    configs=sorted({p['config'] for p in freeze['policy']});models={};gates={}
    for name in configs:
        models[name]=g.Adapter([g.cached(src,a.v4g/'private'/f'rank_{name}.joblib')],list(range(len(cols))))
        gates[name]=g.cached(src,a.v4g/'private'/f'gate_{name}.joblib');need(gates[name] is not None and models[name].models[0] is not None,'missing frozen model')
        for model in models[name].models:
            if hasattr(model,'n_jobs'):model.n_jobs=a.ml_threads
        for gate_models in gates[name]['models'].values():
            if isinstance(gate_models,(tuple,list)):
                for model in gate_models:
                    if hasattr(model,'n_jobs'):model.n_jobs=a.ml_threads
    original=b.checked
    def checked(run,p):return checked_new(a,p) if p.is_relative_to(base) else original(run,p)
    def newpaths(*_):return anc['SP'],tar['SP'],aa,ta
    result=[];conflicts=0;sample=Path(rs['sample'][0]);db=connect(a,a.output/'spill')
    try:
        for i in range((rs['groups']+a.chunk-1)//a.chunk):
            name=f'TEST_{i:02d}';root=base/name;root.mkdir(exist_ok=True,mode=0o700);sp=root/'sample.parquet'
            if not sp.exists():b.copy(db,sp,f"""SELECT eid,ref FROM {b.pq([sample])}
                  ORDER BY hash('v4i_test_shard:'||ref),ref LIMIT {a.chunk} OFFSET {i*a.chunk}""")
            expected=f"SELECT eid,ref FROM {b.pq([sample])} ORDER BY hash('v4i_test_shard:'||ref),ref LIMIT {a.chunk} OFFSET {i*a.chunk}"
            n=db.execute(f'SELECT count(*) FROM {b.pq([sp])}').fetchone()[0]
            need(n==min(a.chunk,rs['groups']-i*a.chunk) and db.execute(f"SELECT count(*) FROM (({expected}) EXCEPT ALL SELECT eid,ref FROM {b.pq([sp])})").fetchone()[0]==0,'sample shard changed')
            with patch.object(b,'checked',side_effect=checked),patch.object(d,'paths',side_effect=newpaths),patch.object(f,'profile_paths',return_value=(anc['SP'],tar['SP'])):
                block=g.pair_block(a,pl,sp,held,root/'v3',root/'v4',side,n,False)
                p,t,fs=f.load_block(a,db,name,block,pl,svd);need(fs+f.SV==cols,'model feature order changed')
            rr={}
            for k in configs:
                r,meta=f.score_frame(a,p,t,cols,models[k]);need(meta==gates[k]['meta'],'gate meta changed')
                r['votes']=0
                for gate in {x['gate'] for x in freeze['policy'] if x['config']==k}:
                    r['p_'+gate]=f.gate_prob(a,r,meta,gate,gates[k]['models'][gate])
                rr[k]=r
            canonical=rr[configs[0]][['eid','truth','known','unknown_reason','top_correct']].copy();items=[]
            for policy in freeze['policy']:
                r=rr[policy['config']];need(r.eid.equals(canonical.eid) and r.truth.equals(canonical.truth) and r.known.equals(canonical.known),'test alignment')
                items.append({'T':(h.mask(r,policy),r.best_ref.to_numpy(),r.top_correct.to_numpy(bool))})
            accepted,correct,conf=h.combine(items,'T');conflicts+=conf
            canonical['accepted']=accepted;canonical['top_correct']=correct;result.append(canonical)
            log('TEST_SHARD',i,n,int(accepted.sum()));del rr,p,t;gc.collect()
    finally:db.close()
    t=pd.concat(result,ignore_index=True);need(t.truth.is_unique and len(t)==rs['groups'],'test grain')
    m=e.Eval(t).metrics(t.accepted.to_numpy(bool))
    return {'status':'PASS' if m['pass'] else 'FAIL','test_consumed':True,'metrics':m,'conflicts_rejected':conflicts,'production_assignments':0,
            'warning':'Reference exact opaque APAC token; projected VPP is point standardization, not simultaneous confidence guarantee.'}
def status(a,state,**kw):
    r={'status':state,'production_assignments':0,'test_consumed':False,'independent_test_required':True,**kw}
    e.atomic(a.output/'status.json',r);log('FINAL',state,a.output/'status.json');return r
def selftest():
    h.selftest()
    # Evaluate frozen union using exact same counter and conflict rule.
    need(v.mi(202609)==v.mi(202608)+1,'temporal cut')
    log('SELFTEST_OK V4I')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--lake-root',default='/dados/abertos/suslabx')
    ap.add_argument('--output',type=Path);ap.add_argument('--input-root',type=Path)
    ap.add_argument('--to-comp',type=int,default=202611);ap.add_argument('--test-groups',type=int,default=100000)
    ap.add_argument('--min-known',type=int,default=16000);ap.add_argument('--memory',default='24GB')
    ap.add_argument('--sql-threads',type=int,default=2);ap.add_argument('--ml-threads',type=int,default=8);ap.add_argument('--chunk',type=int,default=25000)
    ap.add_argument('--self-test',action='store_true');a=ap.parse_args();os.umask(0o077)
    f.verify();need(sha(f.__file__)==h.F_PIN and sha(g.__file__)==G_PIN and sha(h.__file__)==H_PIN,'upstream pin')
    if a.self_test:selftest();return
    need(a.output and 202609<=a.to_comp<=202611 and 400<=a.min_known<=a.test_groups and 800<=a.test_groups<=200000
      and 5000<=a.chunk<=40000 and 1<=a.sql_threads<=4 and 1<=a.ml_threads<=16,'configuration')
    a.lake=Path(a.lake_root);root=a.lake/'state'/'identity'
    for k,n in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),('v4b','pid_v4b_dev_20261218'),('v4c','pid_v4c_dev_20261220'),
                ('v4d','pid_v4d_20261220'),('v4e','pid_v4e_20261221'),('v4f','pid_v4f_20261221'),('v4g','pid_v4g_20261222'),('v4h','pid_v4h_20261223')]:setattr(a,k,root/n)
    need(all(a.output.resolve()!=getattr(a,k).resolve() for k in ('v2','v3','v4b','v4c','v4d','v4e','v4f','v4g','v4h')),'new run required')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700);(a.output/'private').mkdir(exist_ok=True,mode=0o700)
    with (a.v4g/'.lock').open('rb') as s,(a.v4h/'.lock').open('rb') as z,(a.output/'.lock').open('a') as l:
        fcntl.flock(s,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(z,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(l,fcntl.LOCK_EX|fcntl.LOCK_NB)
        freeze=frozen(a);strict,target,held=prior_exposure(a);b.connect=connect
        alt=alt_inventory(a,target,held)
        root,months,inv=discover(a)
        if not months:status(a,'NO_NEW_COMPETENCIES',alternative_reserve=alt);return
        inp=[list(x) for u in b.UFS for m in months for sub in ('PA',*sorted(v.APACS)) for x in inv.get((sub,u,m),[])]
        fp={'code':sha(__file__),'freeze':sha(a.output/'freeze.json'),'input_root':str(root),'input_stats':inp,'months':[v.ym(m) for m in months],
            'test_groups':a.test_groups,'min_known':a.min_known,'chunk':a.chunk,'memory':a.memory,'sql_threads':a.sql_threads,'ml_threads':a.ml_threads,
            'duckdb':duckdb.__version__,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        mf=a.output/'manifest.json'
        if mf.exists():need(e.loadj(mf)==fp,'new competencies/parameters changed; new output required')
        else:e.atomic(mf,fp)
        a.msha=sha(mf);b.verify(inp);cfg=e.loadj(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
        if (a.output/'test_result.json').exists():
            r=e.loadj(a.output/'test_result.json');need(r['manifest']==a.msha,'test result changed');status(a,'V4I_'+r['test']['status'],test=r['test'],sample=r['sample'],months=fp['months'],test_consumed=True,independent_test_required=r['test']['status']!='PASS',alternative_reserve=alt);return
        end=v.ym(months[-1]);tp='T_202609_'+end;ap='A_202309_202608'
        new,side=raw_months(a,inv,months);tar,ta=ep_period(a,new,tp,True)
        rs=reserve(a,strict,tar,ta);summary={k:rs[k] for k in ('eligible_strict','total_labelled','groups')}
        if rs['groups']<a.min_known+400:status(a,'INSUFFICIENT_FRESH_GROUPS',sample=summary,alternative_reserve=alt,months=fp['months']);return
        old={u:[a.v2/'private'/f'mes_{u}_{v.ym(m)}'/'mensal.parquet' for m in range(v.mi(202309),v.mi(202608)+1)] for u in b.UFS}
        for paths in old.values():
            for p in paths:b.checked(a.v2,p)
        anc,aa=ep_period(a,old,ap,False);kn=known_count(a,rs,anc,aa);summary.update(known_possible=kn,unknown_possible=rs['groups']-kn)
        if kn<a.min_known or rs['groups']-kn<400:
            status(a,'INSUFFICIENT_TEST_POWER',sample=summary,alternative_reserve=alt,months=fp['months']);return
        # Reuse historical CEP cache up to Aug 2026.
        p0={'anchor':ap,'target':'T_202608_202608'}
        side={**f.sidecars(a,p0),**side};pl={'uf':'SP','split':'TEST','anchor':ap,'target':tp,'cut':202608,'sample':'V4I_PROSPECTIVE'}
        oldmask=e.rule_mask;e.rule_mask=lambda *ar,**kw:oldmask(*ar,**kw).copy()
        e.atomic(a.output/'test_started.json',{'manifest':a.msha,'sample':summary,'months':fp['months'],'policy_frozen':True,'source_scope':'LOCAL_UNVERIFIED'})
        status(a,'V4I_TEST_RUNNING',sample=summary,months=fp['months'],alternative_reserve=alt)
        r=run_test(a,freeze,rs,pl,anc,aa,tar,ta,side,held)
        need(r['metrics']['shift']['known_groups']==kn and r['metrics']['shift']['unknown_groups']==rs['groups']-kn,'prospective known grain changed')
        e.atomic(a.output/'test_result.json',{'manifest':a.msha,'test':r,'sample':summary})
        status(a,'V4I_'+r['status'],test=r,sample=summary,months=fp['months'],test_consumed=True,independent_test_required=r['status']!='PASS',alternative_reserve=alt)
if __name__=='__main__':main()
