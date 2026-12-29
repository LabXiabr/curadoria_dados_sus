#!/usr/bin/env python3
"""GO AM independent, one-shot evaluation of V4Q FULL5. No training or PID writes.
Retain only reserved hash bucket 90-99, excluding prior labelled targets AND
observed candidate refs. Select before scoring, stratified by open-set reason.
The original per-group V3 masking and per-fold model routing are unchanged.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,contextlib,gc,hashlib,json,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np,pandas as pd
from scipy.stats import beta
import suslabx_pid_v4q_consolidacao as q
p=q.p;o=q.o;n=q.n;g=q.g;b=q.b;d=q.d;e=q.e;f=q.f
need=q.need;sha=q.sha;log=q.log
Q_GO='ac6621e190a9616c3b450558aa2c54ead80c98c98148efaefae38ac3ff521a03'
Q_MODULE='c714111e372e93a3ca7eb02a0156140b8923148cff85b9d6a869a18bc0b8259d'
SCENARIOS=('LATE','TEST','CAL','FIT_B','FIT_A')
REASONS=('NATURAL','MASKED','KNOWN')
PRIORS=(.01,.02,.05,.10,.20)
def scalar(db,sql):return db.execute(sql).fetchall()[0][0]
def report(a,status,**kw):
    # Once an independent block is opened, it remains consumed even after a crash.
    e.atomic(a.output/'status.json',dict(status=status,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        production_assignments=0,test_consumed=(a.p/'opened.json').exists(),independent_test_required=not (status=='V4R_COMPLETE' and kw.get('verdict')=='PASS'),**kw))
def verify_frozen(a):
    qm=e.loadj(a.v4q/'manifest.json');qs=e.loadj(a.v4q/'status.json')
    fp=a.v4q/'private'/'frozen_policy.json';fr=e.loadj(fp)
    need(qm['code']==Q_GO and qm['mode']=='GO' and qs['status']=='V4Q_GO_COMPLETE' and not qs['test_consumed'] and qs['production_assignments']==0,'V4Q GO provenance')
    need(qm['parent_o']==sha(a.v4o/'manifest.json') and qm['parent_p']==sha(a.v4p/'manifest.json'),'V4Q parents')
    need(fr['manifest']==sha(a.v4q/'manifest.json') and fr['winner']==qs['winner'] and fr['selection']=='CAL_POOLED only','frozen policy')
    win=fr['winner'];gold=win['policy'];silver=win['silver_experimental']['0.99']
    need(win['view']=='FULL5' and tuple(win['members'])==p.RANKS and win['gate']=='PAIR','winner changed')
    need(gold['cal_correct']==7257 and gold['cal_precision']==1 and gold['qualifies'] and gold['rule']=='CEP','unexpected gold')
    need(silver['gate']==gold['gate'] and silver['rule']==gold['rule'] and silver['margin_min']==gold['margin_min'] and silver['cut']<gold['cut'],'non-nested silver')
    models=fr['models'];need([z['fold'] for z in models]==list(range(5)),'fold roster')
    for z in models:
        path=Path(z['file']);mark=path.with_suffix('.json')
        need(path==a.v4q/'private'/f"models_fold_{z['fold']}.joblib" and sha(mark)==z['marker_sha256'],'model marker')
        c=e.loadj(mark);need(c['manifest']==fr['manifest'] and c['sha256']==z['sha256'] and c['train_folds']==[j for j in range(5) if j!=z['fold']],'model provenance')
    return qm,qs,fr,sha(fp)
def exposure_files(a):
    old=e.loadj(a.v4d/'freeze.json');b.verify(old['block_stats'])
    paths=set(e.exposed_sources(a,old))
    # V1/V2/V3 previously evaluated targets and distractors, including TEST.
    # Earlier TEST reserves are not the unused V4G-hash reservation.
    for x in e.loadj(a.v3/'manifest.json')['config']['sources']:
        pp=Path(x[0])
        if pp.name=='targets.parquet':
            need(b.stat(pp)==x,'previous target provenance')
            paths.add(pp);pr=pp.parent/'pairs.parquet'
            need(pr.is_file(),'missing prior candidate Parquet '+str(pr));paths.add(pr)
    # V4G/H/J/K/L trained or calibrated on the V4G candidate blocks;
    # V4N/O/P/Q GO use precisely these persisted V3/V4 and PCDT block files.
    # Do not reference the concurrently active V4Q SP run.
    for run in (a.v3,a.v4b,a.v4c,a.v4d,a.v4e,a.v4f,a.v4g,a.v4m,a.v4n,a.v4o,a.v4q):
        need(run.is_dir(),'missing run '+str(run))
        for pattern in ('**/pairs.parquet','**/features.parquet','**/targets.parquet'):
            paths.update(run.glob(pattern))
        rd=run/'private_test'/'reserve.json'
        if rd.is_file():
            z=e.loadj(rd);ss=z.get('samples',[z['sample']] if 'sample' in z else [])
            b.verify(ss);paths.update(Path(x[0]) for x in ss)
    inv=e.loadj(a.v4g/'private'/'inventory.json')
    b.verify(inv['artifacts'])
    paths.update(Path(x) for ps in inv['samples'].values() for x in ps)
    # Preserve prospective SP reserve independently of whether it was scored.
    fresh=a.v4g/'private'/'fresh_late.parquet';need(fresh.is_file(),'fresh SP reserve');paths.add(fresh)
    for run in (a.v4m,a.v4n,a.v4o,a.v4q):
        paths.update((run/'private'/'samples').glob('*.parquet'))
    # V4N held_union contains the reserve itself; don't exclude that as exposure.
    paths={x for x in paths if x.name not in ('held_union.parquet','held.parquet','hold_all.parquet','held_train.parquet')}
    need(len(paths)>50,'exposure inventory too small')
    return [b.stat(x) for x in sorted(paths)]
def sample(a,plans,exposure):
    out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    mark=a.p/'sample_inventory.json'
    if mark.exists():
        z=e.loadj(mark);need(z['manifest']==a.msha,'sample inventory changed');b.verify(z['artifacts']);return z
    db=g.connect(a,a.output/'spill')
    try:
        # Only reserve-bucket refs are required for the exclusion set.
        db.execute('CREATE TEMP TABLE raw_exposed(ref VARCHAR)').fetchall()
        for i,rec in enumerate(exposure):
            x=Path(rec[0]);src=b.pq([x])
            cols={r[0] for r in db.execute('DESCRIBE SELECT * FROM '+src).fetchall()}
            kk=[k for k in ('truth','ref') if k in cols];need(kk,'no label/candidate field '+str(x))
            for k in kk:
                db.execute(f'INSERT INTO raw_exposed SELECT DISTINCT CAST({k} AS VARCHAR) FROM {src} WHERE {k} IS NOT NULL AND {g.bucket("CAST("+k+" AS VARCHAR)")}>=90').fetchall()
            if (i+1)%50==0:log('EXPOSURE_SCAN',i+1,'/',len(exposure))
        db.execute('CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM raw_exposed').fetchall()
        exposed=scalar(db,'SELECT count(*) FROM excluded');db.execute('DROP TABLE raw_exposed').fetchall()
        # Exclusions represent exposed persons, not exclusions from reference dictionary.
        left={'KNOWN':a.known_cap,'NATURAL':a.unknown_cap,'MASKED':a.unknown_cap}
        rows=[];samples=[];arts=[]
        for z,pl in plans.items():
            ap,tp,aa,ta=d.paths(a,pl)
            db.execute(f"""CREATE OR REPLACE TEMP TABLE hist AS SELECT DISTINCT e.ref
                FROM {b.pq(ap)} e JOIN {b.pq(aa)} a USING(ref) WHERE a.ok AND {g.bucket('e.ref')}>=90""").fetchall()
            db.execute(f"""CREATE OR REPLACE TEMP TABLE reserve AS SELECT t.eid,t.ref
                FROM {b.pq(tp)} t JOIN {b.pq(ta)} a USING(ref) WHERE a.ok AND {g.bucket('t.ref')}>=90
                QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4r_ep:'||t.eid),t.eid)=1""").fetchall()
            total=scalar(db,'SELECT count(*) FROM reserve')
            db.execute("""CREATE OR REPLACE TEMP TABLE elig AS SELECT t.eid,t.ref,
                CASE WHEN h.ref IS NULL THEN 'NATURAL' WHEN hash('v3_open:'||t.ref)%5=0 THEN 'MASKED' ELSE 'KNOWN' END reason
                FROM reserve t LEFT JOIN hist h USING(ref)
                WHERE NOT EXISTS (SELECT 1 FROM excluded x WHERE x.ref=t.ref)""").fetchall()
            # Select each stratum BEFORE scoring; draw from newest windows first.
            for reason in REASONS:
                filt=' WHERE reason='+b.q(reason);av=scalar(db,'SELECT count(*) FROM elig'+filt)
                sz=min(av,left[reason]);left[reason]-=sz
                rows.append(dict(scenario=z,reason=reason,bucket_groups=total,eligible=av,selected=sz))
                if not sz:continue
                for i in range(0,sz,a.chunk):
                    nm=f'{z}_{reason}_M{i//a.chunk:03d}';sp=out/(nm+'.parquet')
                    sql=f"SELECT eid,ref FROM elig {filt} ORDER BY hash('v4r_select:{z}:{reason}:'||ref),ref LIMIT {min(a.chunk,sz-i)} OFFSET {i}"
                    # A crash before committing the inventory may restart sampling,
                    # but never resample an already opened independent test.
                    b.copy(db,sp,sql);arts.append(b.stat(sp))
                    samples.append(dict(name=nm,scenario=z,reason=reason,groups=min(a.chunk,sz-i),path=str(sp)))
                    need(scalar(db,f'SELECT count(*) FROM {b.pq([sp])} JOIN excluded USING(ref)')==0,'sample overlap')
                    db.execute(f'INSERT INTO excluded SELECT ref FROM {b.pq([sp])}').fetchall()
                log('RESERVE',z,reason,sz,'/',av)
        # Unique persons across periods and strata, fixed full inventory.
        if arts:
            rel=b.pq([Path(j[0]) for j in arts])
            nn,nd,nh=db.execute(f'SELECT count(*),count(DISTINCT ref),count(*) FILTER (WHERE {g.bucket("ref")}>=90) FROM {rel}').fetchall()[0]
            need(nn==nd==nh==sum(x['groups'] for x in samples),'reserve grain')
        b.verify(exposure);z=dict(manifest=a.msha,excluded_exposed=exposed,rows=rows,samples=samples,artifacts=arts)
        e.atomic(mark,z);b.save_tsv(a.output/'amostragem.tsv',rows);return z
    finally:db.close()
def map_table(db):
    db.register('_map',pd.DataFrame(list(o.CID_MAP.items()),columns=['cid','pcdt']))
    try:db.execute('CREATE TEMP TABLE cid_map AS SELECT * FROM _map').fetchall()
    finally:db.unregister('_map')
def load(a,name,pc,pt,base,v3,features):
    # Identical V4P loader projection for one independent block. Do not add
    # PCDT-only candidates: V4Q FULL5 was trained on base=1.
    rich=['r_'+x for x in features]+['v3_present']+['v_'+x for x in d.EXTRA]
    need(len(set(rich))==len(rich) and not set(rich)&set(o.BASE_FEATS),'rich schema')
    xs=','.join('p.'+x for x in list(dict.fromkeys(o.BASE_FEATS+list(p.PROXY))))
    fs=','.join('cast(f.'+x+' AS DOUBLE) r_'+x for x in features)
    vs=','.join('coalesce(try_cast(v.'+x+' AS DOUBLE),-1.) v_'+x for x in d.EXTRA)
    db=g.connect(a,a.output/'spill')
    try:
        x=db.execute(f"""SELECT p.eid,p.ref,p.y,{xs},{fs},(v.ref IS NOT NULL)::INTEGER v3_present,{vs},f.y raw_y,v.y v3_y
            FROM {b.pq([pc])} p JOIN {b.pq([base])} f ON p.eid=f.eid AND p.ref=f.ref
            LEFT JOIN {b.pq([v3])} v ON p.eid=v.eid AND p.ref=v.ref WHERE p.base=1""").fetchdf()
        y=db.execute('SELECT * FROM '+b.pq([pt])).fetchdf()
        need(len(x)==scalar(db,'SELECT count(*) FROM '+b.pq([pc])+' WHERE base=1') and not x.duplicated(['eid','ref']).any(),'candidate grain')
    finally:db.close()
    need(x.y.eq(x.raw_y).all() and x.loc[x.v3_y.notna(),'y'].eq(x.loc[x.v3_y.notna(),'v3_y']).all(),'pair truth')
    x.drop(columns=['raw_y','v3_y'],inplace=True);need(y.truth.is_unique and y.eid.is_unique,'target grain')
    ti=y.set_index('eid');need(x.y.eq((x.ref.eq(x.eid.map(ti.truth))&x.eid.map(ti.known).fillna(False)).astype(int)).all(),'truth check')
    x['gid']=name+':'+x.eid;y['gid']=name+':'+y.eid;y['scenario']=name.split('_')[0]
    x['pool']=x.groupby('gid',sort=False).gid.transform('size')
    x.drop(columns='eid',inplace=True);x['y']=x.y.astype(np.int8)
    num=list(dict.fromkeys(o.BASE_FEATS+list(p.PROXY)+rich));x[num]=x[num].astype(np.float32)
    y['fold']=y.truth.map(lambda x:int(hashlib.sha256(('v4p_group:'+x).encode()).hexdigest()[:12],16)%5).astype(np.int8)
    x['fold']=x.gid.map(y.set_index('gid').fold).astype(np.int8)
    return x,y,rich
def score(a,spec,plan,held,side,fr):
    nm=spec['name'];root=a.p/'blocks'/nm;root.mkdir(parents=True,exist_ok=True,mode=0o700)
    out=root/'scored.joblib';prev=g.cached(a,out)
    if prev is not None:return prev
    sp=Path(spec['path'])
    base,t,feat,v3=g.pair_block(a,plan,sp,held,root/'v3',root/'v4',side,spec['groups'],False)
    # TEST is not DEV: historical reference dictionary includes withheld people,
    # except the original blinded mask. Empty exclusion matches V3/V4(TEST).
    with patch.object(o,'map_table',side_effect=map_table):
        pc,pt,diag=o.make_block(a,plan,sp,held,base,t,root/'pcdt')
    p.check_block(root/'pcdt',a.msha);p.check_block(root/'v3');p.check_block(root/'v4')
    x,y,rich=load(a,nm,pc,pt,base,v3,feat)
    need(len(y)==spec['groups'] and y.unknown_reason.eq(spec['reason']).all(),'predeclared known/unknown stratum changed')
    outrows=[];ctx=SimpleNamespace(msha=fr['manifest'])
    for k in range(5):
        yy=y[y.fold.eq(k)]
        if yy.empty:continue
        xx=x[x.fold.eq(k)];m0=Path(fr['models'][k]['file'])
        models=g.cached(ctx,m0);need(models is not None and tuple(models)==p.RANKS,'missing frozen models')
        for lab,(cols,mdl) in models.items():
            expected=list(o.BASE_FEATS) if lab=='COMPACT_HGB' else list(o.BASE_FEATS)+rich+(list(p.PROXY) if lab=='PCDT_HGB' else [])
            need(cols==expected,'frozen feature order '+lab)
            if hasattr(mdl,'n_jobs'):mdl.n_jobs=a.ml_threads
        sc=p.rank_predict(a,xx,models);top=q.qtop(xx,yy,sc,rich,tuple(fr['winner']['members']))
        del models,sc,xx;gc.collect()
        # Private rows retain group key for final uniqueness, not for publication.
        outrows.append(top)
    rr=pd.concat(outrows,ignore_index=True)
    need(len(rr)==len(y) and rr.truth.is_unique,'scored group grain')
    g.save(a,out,rr);return rr
def cp(k,n,lower,alpha=.05/4):
    if not n:return 0. if lower else 1.
    if lower:return float(beta.ppf(alpha,k,n-k+1)) if k else 0.
    return float(beta.ppf(1-alpha,k+1,n-k)) if k<n else 1.
def ppv(pi,r,w,q):
    den=pi*(r+w)+(1-pi)*q
    return pi*r/den if den else 0.
def metrics(t,accept):
    # Stratified sample precision is not population precision. Estimate
    # conditional rates, worst of natural/masked false positive rates,
    # and conservative simultaneous one-sided 95% bound (Bonferroni, 4).
    z=p.details(t,accept);nk=z['known'];nn=z['natural_unknown'];nm=z['masked_unknown'];ck=z['correct'];wk=z['wrong_known'];wn=z['wrong_natural'];wm=z['wrong_masked']
    r=ck/max(1,nk);w=wk/max(1,nk);qn=wn/max(1,nn);qm=wm/max(1,nm)
    rl=cp(ck,nk,True);wh=cp(wk,nk,False);qu=max(cp(wn,nn,False),cp(wm,nm,False))
    z.update(natural_fpr=qn,masked_fpr=qm,natural_fpr_upper=cp(wn,nn,False),masked_fpr_upper=cp(wm,nm,False),recall_lower=rl,wrong_known_upper=wh)
    for pi in PRIORS:
        k=f'{int(pi*100):02d}'
        z['projected_ppv_'+k]=ppv(pi,r,w,max(qn,qm)) if min(nk,nn,nm)>0 else 0.
        z['projected_ppv_l95_'+k]=ppv(pi,rl,wh,qu)
    z['homologation_05']=bool(z['accepted']>=400 and min(nk,nn,nm)>=400 and z['precision']>=.995 and z['ci95_lower']>=.99 and z['projected_ppv_l95_05']>=.99)
    z['evidence']='PASS' if z['homologation_05'] else ('OBSERVED_FAIL' if min(nk,nn,nm)>=400 and z['accepted']>=400 and (z['precision']<.995 or z['projected_ppv_05']<.99) else 'INSUFFICIENT_EVIDENCE')
    return z
def evaluate(a,t,fr):
    gold=fr['winner']['policy'];silver=fr['winner']['silver_experimental']['0.99']
    rows=[];pcdt=[];rank=[]
    with patch.object(p,'rule',side_effect=q.qrule):
        for scope,v in [('ALL',t)]+list(t.groupby('scenario')):
            gg=p.accept(v,gold);ss=p.accept(v,silver);need(not (gg&~ss).any(),'nested policy')
            kn=v.known.to_numpy(bool);ok=v.correct.to_numpy(bool);el=v.eligible.to_numpy(bool)
            rank.append(dict(scenario=scope,groups=len(v),known=int(kn.sum()),top_correct=int((kn&ok).sum()),top_eligible_correct=int((kn&ok&el).sum())))
            for layer,mask in [('OURO',gg),('PRATA99_INCREMENTAL',ss&~gg),('OURO_MAIS_PRATA99',ss)]:
                rows.append(dict(scenario=scope,layer=layer,**metrics(v,mask)))
            for pc,sub in v.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                if len(sub)<100:continue
                ga=p.accept(sub,gold);sa=p.accept(sub,silver)
                for layer,mask in [('OURO',ga),('PRATA99_INCREMENTAL',sa&~ga),('OURO_MAIS_PRATA99',sa)]:
                    pcdt.append(dict(scenario=scope,pcdt=pc,layer=layer,**metrics(sub,mask)))
    b.save_tsv(a.output/'metricas.tsv',rows);b.save_tsv(a.output/'pcdt.tsv',pcdt);b.save_tsv(a.output/'ranking.tsv',rank)
    if not pcdt:(a.output/'pcdt.tsv').write_text('status\nNO_STRATUM_N100\n')
    return rows
def mem_ok(a):
    while True:
        if q.expired(a):return False
        avail=int(next(x.split()[1] for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:')))/1024**2
        if avail>=a.min_free_gib:return True
        log('WAIT_MEMORY',round(avail,2),'GiB available; require',a.min_free_gib);time.sleep(60)
def selftest():
    t=pd.DataFrame(dict(known=[True]*500+[False]*1000,correct=[True]*500+[False]*1000,unknown_reason=['KNOWN']*500+['NATURAL']*500+['MASKED']*500))
    z=metrics(t,np.array([True]*500+[False]*1000));need(z['precision']==1 and z['projected_ppv_l95_05']<.99 and not z['homologation_05'],'no false assurance')
    need(cp(0,100000,False)<cp(0,1000,False) and cp(0,0,False)==1,'FPR upper')
    need(ppv(.05,1,0,0)==1 and ppv(.05,0,0,1)==0,'projection')
    # Real DuckDB register/unregister and sample-mask semantics before reserve.
    q.selftest()
    log('SELFTEST_OK V4R: simultaneous bounds and no false assurance')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--output',type=Path);ap.add_argument('--known-cap',type=int,default=30000);ap.add_argument('--unknown-cap',type=int,default=100000)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--memory',default='5GB');ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--ml-threads',type=int,default=2);ap.add_argument('--min-free-gib',type=float,default=8);ap.add_argument('--budget-min',type=int,default=540);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(q.__file__)==Q_MODULE and sha(p.__file__)==q.P_PIN and sha(o.__file__)==q.O_PIN and sha(n.__file__)==o.N_PIN and sha(q.m.__file__)==q.M_PIN and sha(g.__file__)==n.h.G_PIN and sha(f.__file__)==n.h.F_PIN,'upstream code pin')
    if a.self_test:selftest();return
    need(a.output and 1000<=a.known_cap<=100000 and 1000<=a.unknown_cap<=250000 and 1000<=a.chunk<=10000 and a.sql_threads==1 and 1<=a.ml_threads<=10 and 10<=a.budget_min<=1440,'args')
    a.v4q=q.ROOT/'pid_v4q_go_20261224';a.sp_pilot=q.ROOT/'pid_v4m_piloto_20261224';q.init(a)
    with contextlib.ExitStack() as stack:
        for x in (a.v4n,a.v4o,a.v4p,a.v4q):q.lock(stack,x)
        q.lock(stack,a.output,True)
        qm,qs,fr,fp_sha=verify_frozen(a)
        a.frequency=qm['frequency'];a.cap=qm['cap'];a.recent=qm['recent']
        cfg=e.loadj(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
        plans={z:dict(cfg['plans'][z+'_GO'],split='TEST') for z in SCENARIOS}
        source=[b.checked(a.v2,x) for pl in plans.values() for ps in d.paths(a,pl) for x in ps]
        exposure=exposure_files(a)
        fp=dict(code=sha(__file__),q_manifest=fr['manifest'],q_status=sha(a.v4q/'status.json'),frozen=fp_sha,
            plans=plans,sources=source,exposure=exposure,known_cap=a.known_cap,unknown_cap_per_type=a.unknown_cap,chunk=a.chunk,
            mapping=o.MAPPING_SOURCE_SHA256,policy='FULL5 frozen; primary LATE; no tuning; supporting disjoint earlier periods')
        q.set_manifest(a,fp);report(a,'V4R_RESERVING')
        if not mem_ok(a):report(a,'V4R_BUDGET_STOP',stage='MEMORY_BEFORE_RESERVE');return
        inv=sample(a,plans,exposure);specs=inv['samples'];total=sum(x['groups'] for x in specs)
        counts={r:sum(x['groups'] for x in specs if x['reason']==r) for r in REASONS}
        if not total:report(a,'V4R_NO_FRESH_RESERVE',counts=counts,excluded_exposed=inv['excluded_exposed']);return
        # Empty held exclusion because historical anchors of reserve persons must
        # be available in TEST; the original generator applies the blinded mask.
        held=a.p/'empty_exclusion.parquet';db=g.connect(a,a.output/'spill')
        try:
            if not held.exists():b.copy(db,held,'SELECT NULL::VARCHAR ref WHERE FALSE')
            need(scalar(db,'SELECT count(*) FROM '+b.pq([held]))==0,'empty exclusion')
        finally:db.close()
        # Reuse the pinned GO sidecars from V4N if they exist. V4N is read-only.
        side0=a.v4n/'private'/'sidecar';side1=a.p/'sidecar';side1.mkdir(exist_ok=True,mode=0o700)
        if side0.is_dir():
            for src in side0.glob('GO_*.parquet'):
                marker=src.with_suffix('.json')
                if not marker.is_file():continue
                for ss in (src,marker):
                    dest=side1/ss.name
                    if not dest.exists():dest.symlink_to(ss)
        res=[];done=0;side_cache={}
        for sp in specs:
            cache=a.p/'blocks'/sp['name']/'scored.joblib'
            if not cache.with_suffix('.json').exists():
                if not mem_ok(a):
                    report(a,'V4R_BUDGET_STOP',counts=counts,planned=total,completed=done,planned_blocks=len(specs),completed_blocks=len(res));return
                if not (a.p/'opened.json').exists():e.atomic(a.p/'opened.json',dict(manifest=a.msha,opened_at=time.strftime('%Y-%m-%dT%H:%M:%S%z')))
                log('TEST_BLOCK_START',sp['name'],sp['groups'])
            z=sp['scenario']
            if cache.with_suffix('.json').exists():
                t=g.cached(a,cache);need(t is not None and len(t)==sp['groups'],'score checkpoint')
            else:
                if z not in side_cache:side_cache[z]=n.sidecars(a,plans[z])
                t=score(a,sp,plans[z],held,side_cache[z],fr)
            res.append(t);done+=len(t)
            report(a,'V4R_TEST_RUNNING',counts=counts,planned=total,completed=done,planned_blocks=len(specs),completed_blocks=len(res))
            log('TEST_BLOCK_DONE',sp['name'],done,'/',total)
        all_t=pd.concat(res,ignore_index=True);need(len(all_t)==total and all_t.truth.is_unique,'final group overlap')
        need(all_t.unknown_reason.value_counts().to_dict()=={k:v for k,v in counts.items() if v},'final strata counts')
        b.verify(source+exposure+inv['artifacts']);rows=evaluate(a,all_t,fr)
        primary=next((r for r in rows if r['scenario']=='LATE' and r['layer']=='OURO'),None)
        verdict=primary['evidence'] if primary else 'INSUFFICIENT_EVIDENCE'
        report(a,'V4R_COMPLETE',counts=counts,completed=total,planned=total,verdict=verdict,primary=primary,
            pooled=next(r for r in rows if r['scenario']=='ALL' and r['layer']=='OURO'),warning='Independent labelled target groups, prior observed candidate refs excluded; primary LATE only. No score tuning. Stratified observed precision is not population precision. CID-based PCDT proxy; no production assignment.')
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
