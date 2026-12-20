#!/usr/bin/env python3
"""V4D: extensive local development, grouped 5-fold rejection validation,
automated frozen-policy independent test when DEV passes. No PID publication.
Reuses V2/V3/V4B/V4C caches. All individual artifacts stay private.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,fcntl,hashlib,json,math,tempfile,warnings
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
import duckdb,numpy as np,pandas as pd,joblib
from sklearn.ensemble import HistGradientBoostingClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from sklearn.metrics import log_loss
from threadpoolctl import threadpool_limits
import suslabx_pid_v4b_cep as b
import suslabx_pid_v4c_rejeitor as c4
import suslabx_med_trajetoria_v3 as v3m

PIN={'b':c4.B_SHA,'c':'6c415c3c5eab69e0ed76a117b8e0b817a5891843d8d78769fe156d7dd10f2e45',
     'v3':'047846f8992b4b6f5de3a71d9661a4dcf086cba0b69a098f0601b0cfd66d60a1',
     'v2':'446350e20b52307db9155bc30446188239c4027f0b53d02b13b592b7f79a1f7a'}
FIT=('FIT_A','FIT_B','FIT_B_GAP','FIT_C','FIT_C_GAP','FIT_C_LONG','FIT_C_XLONG')
GATE=('GATE','GATE_GAP','GATE_LONG','GATE_XLONG')
CAL=('CAL','CAL_GAP','CAL_LONG','CAL_XLONG')
ZROLES={z:r for r,zs in [('FIT',FIT),('GATE',GATE),('CAL',CAL)] for z in zs}
# Only audited derived numeric features, never opaque IDs, target truth,
# candidate label, or diagnosis/medicine codes.
EXTRA=tuple(dict.fromkeys(c4.EXTRA+tuple(v3m.FEATURES)))
SCOPE={'RECENT':('CAL',),'JOINT':('CAL','CAL_GAP'),'EXTENDED':CAL}
GATES={'RECENT':('GATE',),'JOINT':('GATE','GATE_GAP'),'EXTENDED':GATE}
def need(x,msg):
    if not x:raise RuntimeError(msg)
def sha(p):return b.sha(p)
def st(p):return b.stat(p)
def log(*args):print(*args,flush=True)
def copy(c,p,q):b.copy(c,p,q)
def artifact(p,files,fp):
    mark=p/'done.json'
    if not mark.exists():return False
    j=b.read(mark)
    need(j['fingerprint']==fp,'changed checkpoint '+str(p))
    need(all(st(p/f)[1:]==j['files'][f] for f in files),'damaged checkpoint '+str(p))
    return True
def finish(p,files,fp,**extra):
    b.atomic(p/'done.json',{'fingerprint':fp,'files':{f:st(p/f)[1:] for f in files},**extra})
def paths(a,plan):
    v2=a.v2;u=plan['uf'];ap=plan['anchor'];tp=plan['target']
    return b.episodes(v2,ap,u),b.episodes(v2,tp,u),b.audits(v2,ap),b.audits(v2,tp)
def custom_plan(plans,u,z):
    if z in ('FIT_C_XLONG','GATE_XLONG','CAL_LONG','CAL_XLONG'):
        parent={'FIT_C_XLONG':'FIT_C_LONG','GATE_XLONG':'GATE_LONG','CAL_LONG':'CAL_GAP','CAL_XLONG':'CAL_GAP'}[z]
        p=dict(plans[parent+'_'+u])
        # V3's known development split name preserves held-out exclusion.
        p['anchor']='A_201901_202112' if z=='CAL_LONG' else 'A_201801_202012'
        p['cut']=202112 if z=='CAL_LONG' else 202012
        return p,True
    return plans[z+'_'+u],False
def pair_v3(a,p,sample,held,out,dev):
    out.mkdir(parents=True,exist_ok=True,mode=0o700)
    eps,ts,aa,ta=paths(a,p)
    sources=[b.checked(a.v2,f) for f in eps+ts+aa+ta]+[st(sample),st(held)]
    fp={'plan':p,'sources':sources,'v3code':PIN['v3'],'params':a.params,'dev':dev}
    if artifact(out,['pairs.parquet','targets.parquet'],fp):return
    # Candidate planner reads only the specified sample and historic periods.
    # Split name intentionally belongs to V3.DEVELOP for all DEV cases.
    need((p['split'] in v3m.DEVELOP)==dev,'invalid custom split')
    db=b.connect(a,out/'spill')
    try:
        r=v3m.candidate(db,out,SimpleNamespace(**a.params),p,eps,ts,aa,ta,sample,held)
        b.verify(sources)
        finish(out,['pairs.parquet','targets.parquet'],fp,result=r)
        log('V3 CUSTOM',p['uf'],out.name)
    finally:db.close()
def augment(a,p,sample,held,base,side,out,cap,dev):
    """V4B common candidate/features on custom temporal or new TEST split.
    Reproduces original source masking; on TEST the held tokens must be
    available as historical candidates except for the blinded open-set mask.
    """
    out.mkdir(parents=True,exist_ok=True,mode=0o700)
    ep,tar,au,_=paths(a,p);ap=[side[m] for m in b.months(p['anchor'])];tp=[side[m] for m in b.months(p['target'])]
    src=[b.checked(a.v2,f) for f in ep+tar+au]+[st(x) for x in [sample,held,base/'pairs.parquet',base/'targets.parquet']+ap+tp]
    fp={'plan':p,'sources':src,'cap':cap,'dev':dev,'bcode':PIN['b'],'code':sha(__file__)}
    f=out/'features.parquet';t=out/'targets.parquet'
    if artifact(out,[f.name,t.name],fp):return (f,t,b.read(out/'done.json')['features'])
    db=b.connect(a,out/'spill')
    try:
        db.execute('CREATE TEMP VIEW held AS SELECT ref FROM '+b.pq([held]))
        db.execute('CREATE TEMP VIEW sample AS SELECT DISTINCT ref FROM '+b.pq([sample]))
        if dev:need(db.execute('SELECT count(*) FROM sample JOIN held USING(ref)').fetchone()[0]==0,'DEV/held overlap')
        ex='AND NOT EXISTS (SELECT 1 FROM held h WHERE h.ref=e.ref)' if dev else ''
        db.execute(f"""CREATE TEMP TABLE anc AS SELECT e.eid,e.ref,e.blo,e.bhi,e.sx,e.m0,e.m1,e.peso,e.altura,e.qty,
          {','.join('e.'+x for x in b.FIELDS)} FROM {b.pq(ep)} e JOIN {b.pq(au)} g USING(ref)
          WHERE g.ok {ex} AND NOT (e.ref IN (SELECT ref FROM sample) AND hash('v3_open:'||e.ref)%5=0)""")
        db.execute('CREATE TEMP TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,count(*) ne FROM anc GROUP BY ref')
        db.execute(f"CREATE TEMP TABLE choose AS SELECT * FROM {b.pq([base/'targets.parquet'])} ORDER BY hash('v4a_probe:'||eid),eid LIMIT {int(cap)}")
        need(db.execute('SELECT count(*) FROM choose t WHERE t.known IS DISTINCT FROM EXISTS(SELECT 1 FROM bounds b WHERE b.ref=t.truth)').fetchone()[0]==0,'known mismatch')
        db.execute(f"""CREATE TEMP TABLE tar AS SELECT e.eid,e.blo,e.bhi,e.sx,e.m0,e.m1,e.nm,e.peso,e.altura,e.qty,
          {','.join('e.'+x for x in b.FIELDS)},t.truth,t.known,t.ncand,t.n,t.unknown_reason
          FROM {b.pq(tar)} e JOIN choose t ON e.eid=t.eid AND e.ref=t.truth""")
        need(db.execute('SELECT (SELECT count(*) FROM tar)-(SELECT count(*) FROM choose)').fetchone()[0]==0,'target mismatch')
        db.execute('CREATE TEMP VIEW ac AS SELECT eid,cep FROM '+b.pq(ap))
        db.execute('CREATE TEMP TABLE tc AS SELECT DISTINCT s.eid,s.cep FROM '+b.pq(tp)+' s JOIN tar USING(eid)')
        features=b.make_pairs(db,base/'pairs.parquet')
        copy(db,f,'SELECT * FROM features')
        copy(db,t,"""SELECT t.eid,t.truth,t.known,t.n,t.unknown_reason,t.ncand,t.cids,
          row_number() OVER (ORDER BY hash('v4a_probe:'||t.eid),t.eid) probe_rank,
          coalesce(c.cep_n,0) cep_n,coalesce(u.union_n,0) union_n,coalesce(v.cep_target_n,0) cep_target_n
          FROM tar t LEFT JOIN cep_counts c USING(eid) LEFT JOIN union_counts u USING(eid) LEFT JOIN tc_count v USING(eid)""")
        b.verify(src);finish(out,[f.name,t.name],fp,features=features)
        return f,t,features
    finally:db.close()

def old_blocks(a,u,z,p):
    if z in b.SPLITS:
        cap=a.mfb['fit_cap'] if z.startswith('FIT') else a.mfb['cal_cap']
        return c4.checked_v4b(a.v4b/(u+'_'+z),p,cap),cap
    if z in c4.FIT+c4.GATE:
        cap=a.mfc['new_fit_cap'] if z.startswith('FIT') else a.mfc['gate_cap']
        return c4.checked_v4b(a.v4c/(u+'_'+z),p,cap),cap
    return None,0
def blocks(a,u,plans):
    base_held=a.v3/'private'/'reserve'/'heldout.parquet';b.checked(a.v3,base_held)
    specs={z:custom_plan(plans,u,z) for z in FIT+GATE+CAL}
    side=c4.cached_months(a.v4b,u,[p for p,_ in specs.values()])
    out={}
    # Larger GATE/CAL and long stress cases. Keep previous FIT cache unless
    # --expand-fit selected, to avoid repeating already expensive work.
    for z,(p,custom) in specs.items():
        sample=b.sample(a.v3,p);b.checked(a.v3,sample)
        old,oldcap=old_blocks(a,u,z,p) if not custom else (None,0)
        standard=a.v3/'private'/f'pairs_{z}_{u}'
        if not custom:
            b.checked(a.v3,standard/'targets.parquet');b.checked(a.v3,standard/'pairs.parquet')
        if old and z.startswith('FIT') and not a.expand_fit:
            f,t,feat=old;bp=standard/'pairs.parquet';log('REUSE',u,z,oldcap)
        elif not custom:
            db=duckdb.connect()
            n=db.execute('SELECT count(*) FROM '+b.pq([standard/'targets.parquet'])).fetchone()[0];db.close()
            cap=min(a.dev_cap,n)
            if old and cap<=oldcap:
                f,t,feat=old;bp=standard/'pairs.parquet';log('REUSE',u,z,oldcap)
            else:
                f,t,feat=b.prepare(a,a.v2,a.v3,p,side,a.output/'dev'/f'{u}_{z}',cap)
                bp=standard/'pairs.parquet'
        else:
            vdir=a.output/'dev'/f'{u}_{z}_v3'
            pair_v3(a,p,sample,base_held,vdir,True)
            f,t,feat=augment(a,p,sample,base_held,vdir,side,a.output/'dev'/f'{u}_{z}',a.dev_cap,True);bp=vdir/'pairs.parquet'
        out[z]=(f,t,feat,bp)
    return out
def load(db,block,full=True):
    f,t,base,v=block;src=[st(x) for x in (f,t,v)]
    extra=EXTRA if full else c4.EXTRA
    p=db.execute(f"""SELECT f.*,(v.ref IS NOT NULL)::INTEGER v3_present,
       {','.join(f'coalesce(try_cast(v.{k} AS DOUBLE),-1.) v3_{k}' for k in extra)},v.y v3_label
       FROM {b.pq([f])} f LEFT JOIN {b.pq([v])} v ON f.eid=v.eid AND f.ref=v.ref""").fetchdf()
    targets=db.execute('SELECT * FROM '+b.pq([t])).fetchdf();b.verify(src)
    need(len(p)==int(targets.union_n.sum()) and not p.duplicated(['eid','ref']).any(),'invalid candidate grain')
    need(not targets.eid.duplicated().any() and targets.truth.notna().all(),'invalid target grain')
    need(not ((p.base_present==1)&(p.v3_present!=1)).any() and not ((p.v3_present==1)&(p.v3_label!=p.y)).any(),'candidate label mismatch')
    targets['known']=targets.known.astype(bool)
    ti=targets.set_index('eid')
    need(np.array_equal(p.y.to_numpy(bool),(p.ref.eq(p.eid.map(ti.truth))&p.eid.map(ti.known).fillna(False)).to_numpy(bool)),'label mismatch')
    return p.drop(columns='v3_label'),targets,list(base)+['v3_present']+['v3_'+k for k in extra]
def assert_roles(db,blocks,held):
    db.execute('CREATE TEMP TABLE role_refs(ref VARCHAR,role VARCHAR)')
    for z,(_,t,_,_) in blocks.items():
        db.execute(f'INSERT INTO role_refs SELECT DISTINCT truth,{b.q(ZROLES[z])} FROM {b.pq([t])}').fetchall()
    need(db.execute('SELECT count(*) FROM (SELECT ref FROM role_refs GROUP BY ref HAVING count(DISTINCT role)>1)').fetchone()[0]==0,'role overlap')
    need(db.execute('SELECT count(*) FROM role_refs JOIN '+b.pq([held])+' USING(ref)').fetchone()[0]==0,'held overlap')
    db.execute('DROP TABLE role_refs')
RANKS=('HGB_COMPACT','HGB_RICH','HGB_GAP')
GATEMODELS=('HGB_BINARY','HGB_OPEN','HGB_3CLASS','EXTRATREES')
def fit_rank(a,db,blocks,kind):
    X=[];Y=[];W=[];cols=None
    for z in FIT:
        p,t,fs=load(db,blocks[z],kind!='HGB_COMPACT')
        if cols is None:cols=fs
        need(cols==fs,'feature mismatch')
        y=p.y.to_numpy(np.int8);nneg=(1-p.y).groupby(p.eid).transform('sum').to_numpy()
        w=np.where(y==1,1.,3./np.maximum(nneg,1))
        if kind=='HGB_GAP':
            w*=np.where(p.gap_months.to_numpy()>=12,2.,1.)
            w*=np.where(p.eid.map(t.set_index('eid').known).fillna(False).to_numpy(),1.,1.6)
        X.append(p[cols].to_numpy(np.float32));Y.append(y);W.append(w);del p,t
    x=np.concatenate(X);y=np.concatenate(Y);w=np.concatenate(W);del X,Y,W
    need(y.sum()>=100 and (y==0).sum()>=100,'insufficient FIT')
    leaf=31 if kind=='HGB_COMPACT' else 63
    model=HistGradientBoostingClassifier(max_iter=220 if kind=='HGB_COMPACT' else 320,learning_rate=.05,max_leaf_nodes=leaf,
          min_samples_leaf=60,l2_regularization=4.,early_stopping=False,random_state=36222)
    with threadpool_limits(limits=a.ml_threads):model.fit(x,y,sample_weight=w)
    return model,cols
def score(a,db,block,rank,cols,kind):
    p,t,fs=load(db,block,kind!='HGB_COMPACT');need(fs==cols,'model feature mismatch')
    with warnings.catch_warnings(),threadpool_limits(limits=a.ml_threads):
        warnings.simplefilter('ignore',pd.errors.PerformanceWarning)
        d,meta,pp=c4.target_scores(p,t,cols,rank)
    d=d.copy()
    index=d.set_index('eid')
    # Competing evidence: not simply margin of the best two predicted pairs.
    rule={
     'comp_precise':(pp.cep_overlap_n>0)&(pp.birth_gap==0)&(pp.sex_match==1),
     'comp_clinical':(pp.cep_overlap_n>0)&(pp.birth_gap==0)&(pp.last_meds_j>=.5)&(pp.last_cids_j>=.5),
     'comp_dual':(pp.base_present==1)&(pp.cep_present==1)}
    for k,val in rule.items():
        index[k]=val.groupby(pp.eid).sum().reindex(index.index).fillna(0);meta.append(k)
    index['clinical_top']=((index.top_cep_overlap_n>0)&(index.top_birth_gap==0)&(index.top_last_meds_j>=.5)&(index.top_last_cids_j>=.5)).astype(int);meta.append('clinical_top')
    d=index.reset_index()
    return d,meta,c4.retrieval('', '',pp,d)
def hgb(leaf=15,it=190):
    return HistGradientBoostingClassifier(max_iter=it,learning_rate=.05,max_leaf_nodes=leaf,min_samples_leaf=65,
          l2_regularization=5.,early_stopping=False,random_state=36223)
def train_gate(a,d,meta,kind):
    d=d[d.best_ref.notna()]
    X=d[meta].to_numpy(np.float32);correct=d.top_correct.to_numpy(np.int8);known=d.known.to_numpy(bool)
    need(correct.sum()>=100 and (correct==0).sum()>=100,'insufficient GATE')
    with threadpool_limits(limits=a.ml_threads):
        if kind=='HGB_BINARY':return (hgb().fit(X,correct),)
        if kind=='HGB_3CLASS':
            # Correct winner, wrong winner despite existing reference, absent.
            y=np.where(correct==1,2,np.where(known,1,0));need(len(set(y))==3,'missing gate class')
            return (hgb(31,230).fit(X,y),)
        if kind=='HGB_OPEN':
            need(known.sum()>=100 and (~known).sum()>=100 and (correct[known]==0).sum()>=50,'insufficient open-set labels')
            return (hgb(31,230).fit(X,known.astype(int)),hgb().fit(X[known],correct[known]))
        if kind=='EXTRATREES':
            return (ExtraTreesClassifier(n_estimators=240,max_depth=22,min_samples_leaf=4,max_features=.7,
                n_jobs=a.ml_threads,random_state=36224).fit(np.nan_to_num(X,nan=-1.),correct),)
        raise ValueError(kind)
def probability(a,d,meta,kind,model):
    out=np.full(len(d),np.nan);m=d.best_ref.notna().to_numpy()
    if not m.any():return out
    X=d.loc[m,meta].to_numpy(np.float32)
    with threadpool_limits(limits=a.ml_threads):
        if kind=='HGB_3CLASS':out[m]=model[0].predict_proba(X)[:,list(model[0].classes_).index(2)]
        elif kind=='HGB_OPEN':out[m]=model[0].predict_proba(X)[:,1]*model[1].predict_proba(X)[:,1]
        elif kind=='EXTRATREES':out[m]=model[0].predict_proba(np.nan_to_num(X,nan=-1.))[:,1]
        else:out[m]=model[0].predict_proba(X)[:,1]
    return out
def cv_gate(a,g,meta,kind):
    # All windows for a true ref stay in the same fold. Rank is already
    # independent (FIT groups), only GATE rejector varies here.
    oof=np.full(len(g),np.nan);fold=np.full(len(g),-1)
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(g,groups=g.truth)):
        need(set(g.truth.iloc[tr]).isdisjoint(g.truth.iloc[va]),'fold overlap')
        m=train_gate(a,g.iloc[tr],meta,kind)
        oof[va]=probability(a,g.iloc[va],meta,kind,m);fold[va]=i
    need((fold>=0).all() and np.unique(fold).size==5 and np.isfinite(oof[g.best_ref.notna()]).all(),'incomplete OOF')
    d=g.copy();d['rejector_score']=oof;d['fold']=fold
    return d,train_gate(a,g,meta,kind)
class Metrics:
    """Identical grouped Wilson criteria as V4B, vectorized for large grids."""
    def __init__(self,d):
        self.d=d;self.known=d.known.to_numpy(bool);self.correct=d.top_correct.to_numpy(bool)
        self.group,self.ids=pd.factorize(d.truth,sort=False);self.ng=len(self.ids)
        need((self.group>=0).all(),'missing truth')
        self.unknown=self.group[~self.known];self.nu=len(np.unique(self.unknown))
        self.known_n=int(self.known.sum())
    def __call__(self,mask):
        mask=np.asarray(mask,dtype=bool);n=int(mask.sum());nc=int((mask&self.correct).sum())
        acc=np.bincount(self.group[mask],minlength=self.ng)>0
        bad=np.bincount(self.group[mask&~self.correct],minlength=self.ng)>0
        ng=int(acc.sum());good=int((acc&~bad).sum())
        nuacc=len(np.unique(self.group[mask&~self.known]));lo=b.wilson(good,ng)[0];hi=b.wilson(nuacc,self.nu)[1]
        return dict(episodes=len(mask),known=self.known_n,accepted=n,correct=nc,precision=nc/n if n else None,
          recall_known=nc/self.known_n if self.known_n else None,accepted_groups=ng,group_ci95_lower=lo,
          unknown_groups=self.nu,unknown_accepted_groups=nuacc,unknown_ci95_upper=hi,
          gate_dev=bool(n and nc/n>=.99 and ng>=400 and self.nu>=400 and lo>=.99 and hi<=.01))
def masks(d,scope,rule):
    m=(d.best_ref.notna()&(d.ncand<=64)&(d.cep_n<=64)&(d.union_n<=64)&(d.top_sex_match==1)&(d.margin>1e-9)
       &(d.top_gap_months>=0)&(d.top_gap_months<={'RECENT':6,'JOINT':18,'EXTENDED':36}[scope]))
    if rule=='DUAL':m &= d.dual_top.eq(1)
    elif rule=='CEP_BIRTH':m &= d.cep_birth_top.eq(1)
    elif rule=='CLINICAL':m &= d.clinical_top.eq(1)&d.comp_clinical.le(1)
    elif rule!='ALL':raise ValueError(rule)
    return m.to_numpy(bool)
def apply_policy(d,p):
    return masks(d,p['scope'],p['rule'])&(d.score.to_numpy()>=p['pair_min'])&(d.margin.to_numpy()>=p['margin_min'])&(d.rejector_score.to_numpy()>=p['gate_min'])
def evaluate(data,p,splitnames):
    out={}
    for z in splitnames:
        d=data[z];out[z]=Metrics(d)(apply_policy(d,p))
    return out
def quality(ms):
    return min(min((x['precision'] or 0)/.99,x['group_ci95_lower']/.99,
         .01/max(x['unknown_ci95_upper'],1e-12),x['accepted_groups']/400,x['unknown_groups']/400) for x in ms.values())
def oof_search(a,oof,kind,rk,u):
    selected=[];summary=[]
    for scope,zs in GATES.items():
        dd={z:oof[oof.scenario==z].copy() for z in zs};eng={z:Metrics(dd[z]) for z in zs}
        arr={z:(dd[z].score.to_numpy(),dd[z].margin.to_numpy(),dd[z].rejector_score.to_numpy()) for z in zs}
        trials=[]
        for rule in ('ALL','DUAL','CEP_BIRTH','CLINICAL'):
            bm={z:masks(dd[z],scope,rule) for z in zs}
            for s in (.70,.80,.85,.90,.95,.985,.99,.995):
             for margin in (.02,.05,.10,.25,.30,.50):
              for g in (.80,.90,.95,.97,.98,.99,.995,.997,.999,.9995,.9999):
                ms={z:eng[z](bm[z]&(arr[z][0]>=s)&(arr[z][1]>=margin)&(arr[z][2]>=g)) for z in zs}
                p=dict(uf=u,rank=rk,gate=kind,scope=scope,rule=rule,pair_min=s,margin_min=margin,gate_min=g)
                trials.append((p,ms,all(x['gate_dev'] for x in ms.values()),sum(x['correct'] for x in ms.values()),quality(ms)))
        # Pick limited candidates *before* CAL. Top per rule + near-miss
        # policies. No independent TEST is used for model selection.
        passed=[x for x in trials if x[2]]
        summary.append(dict(uf=u,rank=rk,gate=kind,scope=scope,trials=len(trials),oof_pass=len(passed),
             best_correct=max((x[3] for x in passed),default=0)))
        picks=sorted(trials,key=lambda x:(x[2],x[3] if x[2] else x[4],x[4],x[3]),reverse=True)
        best=[];seen=set()
        for p,ms,ok,n,q in picks:
            # retain top 3 + best by each evidence rule
            key=p['rule']
            if len(best)<3 or key not in seen:
                best.append((p,ms,ok));seen.add(key)
            if len(best)>=7 or (len(best)>=3 and len(seen)==4):break
        selected.extend(best)
    return selected,summary
def flat(p,phase,ms):
    return {**p,'phase':phase,**{z+'_'+k:v for z,x in ms.items() for k,v in x.items()}}
def train_u(a,u,blocks):
    db=b.connect(a,a.output/'spill');assert_roles(db,blocks,a.v3/'private'/'reserve'/'heldout.parquet')
    records=[];folds=[];all_search=[];winners={};tries=[]
    try:
      for rk in RANKS:
        rank,cols=fit_rank(a,db,blocks,rk)
        gparts=[];cs={};meta=None
        for z in GATE+CAL:
            d,mm,retr=score(a,db,blocks[z],rank,cols,rk)
            need(meta is None or meta==mm,'meta mismatch');meta=mm;d['scenario']=z
            if z in GATE:gparts.append(d)
            else:cs[z]=d
        g=pd.concat(gparts,ignore_index=True);del gparts
        for kind in GATEMODELS:
            log('MODEL',u,rk,kind)
            oof,gate=cv_gate(a,g,meta,kind)
            picked,search=oof_search(a,oof,kind,rk,u);all_search+=search
            cal={z:d.assign(rejector_score=probability(a,d,meta,kind,gate)) for z,d in cs.items()}
            for p,oms,ook in picked:
                ms=evaluate(cal,p,SCOPE[p['scope']])
                ok=all(x['gate_dev'] for x in ms.values())
                recent_or_joint=p['scope']
                # OOF approval and CAL approval BOTH mandatory.
                approved=bool(ok and ook)
                stress=evaluate(cal,p,CAL)
                p2={**p,'oof_approved':ook,'cal_approved':ok,'eligible_for_test':approved,
                    'oof_metrics':oms,'cal_metrics':ms,'stress_metrics':stress}
                tries.append(p2)
                # Keep aggregate CAL and development OOF results together.
                records.append({**p,'oof_approved':ook,'cal_approved':ok,'eligible_for_test':approved,
                    'oof_json':json.dumps(oms,sort_keys=True),'cal_json':json.dumps(ms,sort_keys=True),
                    'stress_json':json.dumps(stress,sort_keys=True)})
                if approved:
                    n=sum(x['correct'] for x in ms.values())
                    if recent_or_joint not in winners or n>winners[recent_or_joint][0]:
                        dpath=a.output/'private_models'/f'{u}_{recent_or_joint}.joblib'
                        tmp=dpath.with_suffix('.tmp')
                        joblib.dump(dict(rank=rank,features=cols,gate=gate,meta=meta,rank_kind=rk,gate_kind=kind,policy=p),tmp,compress=3)
                        os.replace(tmp,dpath)
                        winners[recent_or_joint]=(n,p2,str(dpath),sha(dpath))
                        log('DEV PASS',u,recent_or_joint,n)
        del rank,g,cs
      # Broader scope has priority, not a lower threshold.
      best=winners.get('EXTENDED') or winners.get('JOINT') or winners.get('RECENT')
      if best:
        _,result,modelpath,msha=best
        # Fold-specific diagnostics of the selected design, without retuning
        # from final CAL or TEST. Reproduce exact FIT/GATE model.
        p={k:result[k] for k in ['uf','rank','gate','scope','rule','pair_min','margin_min','gate_min']}
        rank,cols=fit_rank(a,db,blocks,p['rank']);gparts=[];meta=None
        for z in GATE:
            d,meta,_=score(a,db,blocks[z],rank,cols,p['rank']);d['scenario']=z;gparts.append(d)
        g=pd.concat(gparts,ignore_index=True);oof,_=cv_gate(a,g,meta,p['gate'])
        for z in GATE:
            for i in range(5):
                d=oof[(oof.scenario==z)&(oof.fold==i)]
                folds.append({'uf':u,'scope':p['scope'],'split':z,'fold':i,**Metrics(d)(apply_policy(d,p))})
        frozen={'uf':u,'qualified':True,'result':result,'model':modelpath,'model_sha256':msha}
      else:
        closest=max(tries,key=lambda x:(quality(x['cal_metrics']),sum(i['correct'] for i in x['cal_metrics'].values())))
        frozen={'uf':u,'qualified':False,'closest':closest,'reason':'No jointly OOF and CAL qualified policy'}
      return frozen,records,all_search,folds
    finally:db.close()
def enc_blocks(bs):return {z:[str(f),str(t),feat,str(v)] for z,(f,t,feat,v) in bs.items()}
def dec_blocks(bs):return {z:(Path(f),Path(t),feat,Path(v)) for z,(f,t,feat,v) in bs.items()}
def reserve(a,frozen,index,plans):
    """Fresh groups: no old target truth, no observed V3/V4 dev candidate ref.
    May be small or shifted toward new patients. Report instead of weakening
    exclusion or selecting another TEST after seeing performance.
    """
    out=a.output/'private_test';out.mkdir(exist_ok=True,mode=0o700)
    marker=out/'reserve.json'
    fp={'freeze':sha(a.output/'freeze.json'),'groups':a.test_groups,'code':sha(__file__)}
    if marker.exists():
        j=b.read(marker);need(j['fingerprint']==fp,'reserve changed');b.verify(j['samples']);b.verify(j['sources']);return j
    db=b.connect(a,out/'spill')
    try:
        seen=a.v3/'private'/'reserve'/'seen.parquet';held=a.v3/'private'/'reserve'/'heldout.parquet'
        b.checked(a.v3,seen);b.checked(a.v3,held)
        src=[seen,held]
        # All V3 labeled DEV targets and candidate refs.
        for u in b.UFS:
            for z in ('FIT_A','FIT_B','FIT_C','GATE','CAL'):
                f=a.v3/'private'/f'sample_{z}_{u}'/'targets.parquet';b.checked(a.v3,f);src.append(f)
            for z in v3m.DEVELOP:
                f=a.v3/'private'/f'pairs_{z}_{u}'/'pairs.parquet';b.checked(a.v3,f);src.append(f)
        # Previous V4B/V4C and current V4D actual supervised candidate refs.
        for run in (a.v4b,a.v4c):
            src+=sorted(run.glob('*/features.parquet'))
        for us in index.values():
            src += [Path(x[0]) for x in us.values()]
        src=list(dict.fromkeys(src));stats=[st(x) for x in src]
        db.execute('CREATE TEMP TABLE exposed AS SELECT DISTINCT ref FROM '+b.pq(src)+' WHERE ref IS NOT NULL')
        samples=[];report=[]
        for fu in frozen:
            if not fu['qualified']:continue
            u=fu['uf'];p=plans['TEST_'+u]
            eps=b.episodes(a.v2,p['target'],u);aud=b.audits(a.v2,p['target'])
            for f in eps+aud:b.checked(a.v2,f)
            fname=out/f'{u}_sample.parquet'
            db.execute(f"""CREATE OR REPLACE TEMP VIEW eligible AS
              SELECT e.eid,e.ref FROM {b.pq(eps)} e JOIN {b.pq(aud)} g USING(ref)
              WHERE g.ok AND NOT EXISTS(SELECT 1 FROM exposed x WHERE x.ref=e.ref)""")
            db.execute(f"""CREATE OR REPLACE TEMP TABLE groups_selected AS
              SELECT ref FROM eligible GROUP BY ref ORDER BY hash('v4d_holdout_20261220:'||ref),ref LIMIT {int(a.test_groups)}""")
            copy(db,fname,"""SELECT e.eid,e.ref FROM eligible e JOIN groups_selected USING(ref)
                QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v4d_holdout_episode:'||eid),eid)<=2""")
            need(db.execute('SELECT count(*) FROM '+b.pq([fname])+' x JOIN exposed USING(ref)').fetchone()[0]==0,'fresh reserve overlaps prior')
            n,ng=db.execute('SELECT count(*),count(DISTINCT ref) FROM '+b.pq([fname])).fetchone()
            db.execute('INSERT INTO exposed SELECT DISTINCT ref FROM '+b.pq([fname])).fetchall()
            report.append({'uf':u,'episodes':int(n),'groups':int(ng),'exposure_excluded':True})
            samples.append(st(fname))
        b.verify(stats);j={'fingerprint':fp,'samples':samples,'report':report,'sources':stats}
        b.atomic(marker,j);return j
    finally:db.close()
def test_sidecars(a,u,ps):
    old=a.v4b/'sidecar';new=a.output/'private_test'/'sidecar';new.mkdir(exist_ok=True,mode=0o700)
    key=(a.v4b/'.cep_secret').read_text();keysha=hashlib.sha256(key.encode()).hexdigest()
    raw=defaultdict(list)
    for sub,uf,comp,rel,n,t in b.read(a.v2/'manifest.json')['config']['inputs']:
        if sub=='AM' and uf==u:raw[str(comp)].append([str(Path(a.root_native)/rel),n,t])
    out={}
    for m in sorted({mm for p in ps for window in (p['anchor'],p['target']) for mm in b.months(window)}):
        f=old/f'{u}_{m}.parquet';mark=old/f'{u}_{m}.json'
        if f.exists() and mark.exists():
            j=b.read(mark);need(j['fingerprint']['key_sha256']==keysha and j['fingerprint']['code_sha256']==PIN['b'] and st(f)[1]==j['size'],'CEP cache mismatch')
            b.verify(j['fingerprint']['sources']);out[m]=f
        else:
            need(raw[m],'native AM absent in source manifest')
            out[m],_=b.build_month(a,a.v2,u,m,raw[m],key,new)
    return out
def final_test(a,frozen,index,plans):
    if not any(x['qualified'] for x in frozen):return {'status':'NO_DEV_POLICY','test_consumed':False,'results':[]}
    r=reserve(a,frozen,index,plans)
    results=[];consumed=False
    for fu in frozen:
        if not fu['qualified']:continue
        u=fu['uf'];rep=next(x for x in r['report'] if x['uf']==u)
        f=a.output/'private_test'/f'{u}_sample.parquet'
        if rep['groups']<800:
            results.append({'uf':u,'status':'INSUFFICIENT_FRESH_GROUPS','reserve':rep,'production_authorized':False});continue
        pmodel=Path(fu['model']);need(sha(pmodel)==fu['model_sha256'],'frozen model mutated')
        model=joblib.load(pmodel);p=model['policy']
        ps={z:plans[z+'_'+u] for z in ('TEST','TEST_GAP')}
        if p['scope']=='EXTENDED':
            for z,anchor,cut in (
                ('TEST_LONG','A_201907_202206' if u=='GO' else 'A_202007_202306',202206 if u=='GO' else 202306),
                ('TEST_XLONG','A_201901_202112' if u=='GO' else 'A_201907_202206',202112 if u=='GO' else 202206)):
                plan=dict(ps['TEST_GAP']);plan['anchor']=anchor;plan['cut']=cut;ps[z]=plan
        side=test_sidecars(a,u,list(ps.values()));held=a.v3/'private'/'reserve'/'heldout.parquet'
        ms={}
        for z,plan in ps.items():
            work=a.output/'private_test'/f'{u}_{z}'
            vdir=work/'v3';work.mkdir(exist_ok=True,mode=0o700)
            pair_v3(a,plan,f,held,vdir,False)
            a4=augment(a,plan,f,held,vdir,side,work/'v4',rep['episodes'],False)
            db=b.connect(a,work/'spill')
            try:d,meta,_=score(a,db,(*a4,vdir/'pairs.parquet'),model['rank'],model['features'],p['rank'])
            finally:db.close()
            need(meta==model['meta'],'TEST meta mismatch')
            d['rejector_score']=probability(a,d,meta,p['gate'],model['gate'])
            ms[z]=Metrics(d)(apply_policy(d,p));consumed=True
        ok=all(m['gate_dev'] for m in ms.values()) if p['scope'] in ('JOINT','EXTENDED') else (
            ms['TEST']['gate_dev'] and ms['TEST_GAP']['accepted']==0 and
            ms['TEST_GAP']['unknown_ci95_upper']<=.01 and ms['TEST_GAP']['unknown_groups']>=400)
        results.append({'uf':u,'scope':p['scope'],'reserve':rep,'status':'TEST_PASSED' if ok else 'TEST_FAILED',
            'metrics':ms,'production_authorized':False,'warning':'Audit-qualified CNS is operational reference, not verified civil identity.'})
    return {'status':'TEST_COMPLETE','test_consumed':consumed,'results':results}
def selftest():
    # Synthetic group-fold open-set test; strict metrics agree with V4B.
    rng=np.random.default_rng(71);n=1500;known=np.arange(n)<800;correct=known&(rng.random(n)>.1)
    d=pd.DataFrame(dict(truth=['g'+str(i) for i in range(n)],best_ref=['x']*n,known=known,top_correct=correct,
      score=np.where(correct,.99,.1),margin=.5,ncand=1,cep_n=1,union_n=1,top_sex_match=1,top_gap_months=3,
      dual_top=1,cep_birth_top=1,clinical_top=1,comp_clinical=1))
    d['best_ref']=np.where(correct,d.truth,'wrong')
    x=np.arange(n)%2==0
    need(Metrics(d)(x)==b.metrics(d,pd.Series(x)),'fast metric mismatch')
    g=pd.concat([d.assign(scenario='GATE'),d.assign(scenario='GATE_GAP')],ignore_index=True)
    a=SimpleNamespace(ml_threads=1)
    for kind in GATEMODELS:
        oof,m=cv_gate(a,g,['score','margin'],kind)
        need(oof.groupby('truth').fold.nunique().max()==1,'group leakage across windows')
        need(oof.loc[oof.top_correct,'rejector_score'].mean()>oof.loc[~oof.top_correct,'rejector_score'].mean(),'synthetic rejection failure')
    d['rejector_score']=1.;p=dict(scope='RECENT',rule='ALL',pair_min=0,gate_min=0,margin_min=0)
    d.loc[0,'ncand']=65;d.loc[1,'top_gap_months']=12
    need(not apply_policy(d,p)[:2].any(),'strict guard failed')
    # Exercise real V3 candidate SQL and V4B CEP augmentation on a synthetic
    # fixture; no patient data or real reference labels are accessed.
    from unittest.mock import patch
    original=v3m.candidate
    def wrap(c,temp,a,p,eps,ts,aa,ta,sample,held):
        result=original(c,temp,a,p,eps,ts,aa,ta,sample,held)
        root=temp.parent;side=root/'mock_side.parquet'
        copy(c,side,"SELECT 'a1' eid,'synthetic' cep UNION ALL SELECT 't1','synthetic'")
        plan=dict(p,anchor='A_202306_202306',target='T_202307_202307')
        with patch(__name__+'.paths',return_value=(eps,ts,aa,ta)),patch.object(b,'checked',side_effect=lambda a,f:st(f)):
            block=augment(SimpleNamespace(v2=root,memory='2GB'),plan,sample,held,temp,
                {'202306':side,'202307':side},root/'v4fixture',100,False)
        db=duckdb.connect()
        try:
            pairs,targets,fs=load(db,(*block,temp/'pairs.parquet'),True)
            need(len(pairs)==len(targets)==1,'integrated fixture grain')
            class Fake:
                def predict_proba(self,x):return np.tile([.001,.999],(len(x),1))
            d,meta,_=score(SimpleNamespace(ml_threads=1),db,(*block,temp/'pairs.parquet'),Fake(),fs,'HGB_RICH')
            need(d.top_correct.iloc[0]==1,'integrated fixture ranking')
        finally:db.close()
        return result
    with patch.object(v3m,'candidate',side_effect=wrap):
        v3m.selftest(SimpleNamespace(memory='2GB',workers=1,broad_freq=64,strong_freq=128,max_candidates=64))
    log('SELFTEST_OK: group folds, 4 rejectors, vectorized metrics, refusal guards, V3/V4B integrated fixture')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',default='/dados/abertos/suslabx')
    ap.add_argument('--output',type=Path);ap.add_argument('--uf',nargs='+',choices=b.UFS,default=list(b.UFS))
    ap.add_argument('--dev-cap',type=int,default=24000);ap.add_argument('--expand-fit',action='store_true')
    ap.add_argument('--test-groups',type=int,default=16000);ap.add_argument('--memory',default='20GB')
    ap.add_argument('--ml-threads',type=int,default=4);ap.add_argument('--self-test',action='store_true')
    ap.add_argument('--dev-only',action='store_true')
    a=ap.parse_args();os.umask(0o077)
    for m,k in [(b,'b'),(c4,'c'),(v3m,'v3'),(v3m.v2,'v2')]:need(sha(m.__file__)==PIN[k],'pinned module mismatch')
    if a.self_test:selftest();return
    need(a.output and 6000<=a.dev_cap<=32000 and 800<=a.test_groups<=30000 and 1<=a.ml_threads<=8,'invalid settings')
    root=Path(a.lake_root)/'state'/'identity'
    a.v2=root/'med_traj_v2_go_sp_20261213';a.v3=root/'med_traj_v3_go_sp_20261215'
    a.v4b=root/'pid_v4b_dev_20261218';a.v4c=root/'pid_v4c_dev_20261220'
    need(all(a.output.resolve()!=p.resolve() for p in (a.v2,a.v3,a.v4b,a.v4c)),'new output required')
    for p in (a.v2,a.v3):
        j=b.read(p/'reports'/'final.json');need(j['status']=='FINALIZADO' and j['aplicados']==0,'source incomplete/applied')
    for p in (a.v4b,a.v4c):
        j=b.read(p/'status.json');need(j['status']=='DEV_ONLY_COMPLETE' and j['production_assignments']==0,'source incomplete/applied')
    a.mfb=b.read(a.v4b/'manifest.json');a.mfc=b.read(a.v4c/'manifest.json')
    need(a.mfb['code']==PIN['b'] and a.mfc['code']==PIN['c'] and a.mfc['v4b_manifest']==sha(a.v4b/'manifest.json'),'source code or provenance mismatch')
    need(a.mfb['v2']==sha(a.v2/'manifest.json') and a.mfb['v3']==sha(a.v3/'manifest.json'),'source manifests changed')
    cfg=b.read(a.v3/'manifest.json')['config'];plans=cfg['plans']
    a.root_native=b.read(a.v2/'manifest.json')['config']['root']
    a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    for x in ('dev','private_models'): (a.output/x).mkdir(exist_ok=True,mode=0o700)
    with (a.v4b/'.lock').open('rb') as lb,(a.v4c/'.lock').open('rb') as lc,(a.output/'.lock').open('a') as l:
        for lk,mode in ((lb,fcntl.LOCK_SH),(lc,fcntl.LOCK_SH),(l,fcntl.LOCK_EX)):fcntl.flock(lk,mode|fcntl.LOCK_NB)
        mf=a.output/'manifest.json'
        fp={'code':sha(__file__),'pin':PIN,'sources':{p.name:sha(p/'manifest.json') for p in (a.v2,a.v3,a.v4b,a.v4c)},
             'uf':a.uf,'dev_cap':a.dev_cap,'expand_fit':a.expand_fit,'test_groups':a.test_groups,'ml_threads':a.ml_threads,
             'duckdb':duckdb.__version__,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        if mf.exists():need(b.read(mf)==fp,'configuration changed; new output required')
        else:b.atomic(mf,fp)
        ff=a.output/'freeze.json'
        if ff.exists():
            j=b.read(ff);need(j['manifest']==sha(mf),'frozen manifest mismatch')
            frozen=j['policies'];index=j['blocks'];b.verify(j['block_stats'])
            for r in frozen:
                if r['qualified']:need(sha(r['model'])==r['model_sha256'],'frozen model integrity')
        else:
            frozen=[];index={};records=[];search=[];fold=[]
            for u in a.uf:
                done=a.output/f'{u}_dev_result.json'
                if done.exists():
                    j=b.read(done);need(j['manifest']==sha(mf),'UF checkpoint changed')
                    fz,rows,ss,fs,idx=j['frozen'],j['rows'],j['search'],j['folds'],j['blocks']
                    if fz['qualified']:need(sha(fz['model'])==fz['model_sha256'],'UF model checkpoint')
                else:
                    bs=blocks(a,u,plans);fz,rows,ss,fs=train_u(a,u,bs);idx=enc_blocks(bs)
                    b.atomic(done,{'manifest':sha(mf),'frozen':fz,'rows':rows,'search':ss,'folds':fs,'blocks':idx})
                frozen.append(fz);index[u]=idx;records+=rows;search+=ss;fold+=fs
                b.save_tsv(a.output/'experimentos.tsv',records);b.save_tsv(a.output/'oof_grid_resumo.tsv',search)
                if fold:b.save_tsv(a.output/'folds.tsv',fold)
                b.atomic(a.output/'progress_dev.json',{'completed_uf':[x['uf'] for x in frozen],'policies':frozen})
            b.atomic(ff,{'manifest':sha(mf),'policies':frozen,'blocks':index,'test_opened':False,
                'block_stats':[st(Path(x[i])) for uidx in index.values() for x in uidx.values() for i in (0,1,3)]})
        # Do not reselect a policy after TEST. Use the frozen model only.
        tf=a.output/'test_result.json'
        if a.dev_only:test={'status':'DEV_ONLY','test_consumed':False,'results':[]}
        elif tf.exists():
            j=b.read(tf);need(j['freeze_sha256']==sha(ff),'TEST freeze changed');test=j['test']
        else:
            test=final_test(a,frozen,index,plans);b.atomic(tf,{'freeze_sha256':sha(ff),'test':test})
        public=[]
        for x in frozen:
            public.append({k:v for k,v in x.items() if k not in ('model','model_sha256')})
        b.atomic(a.output/'status.json',{'status':'V4D_COMPLETE','production_assignments':0,'fixed_policy':public,'test':test,
            'warning':'DEV grid selection; grouped CV of rejector with FIT-independent ranker; fresh TEST excluded all previous target groups and observed V3/V4 DEV candidate refs; no automatic production update.'})
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
