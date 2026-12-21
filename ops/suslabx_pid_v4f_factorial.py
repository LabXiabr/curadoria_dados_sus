#!/usr/bin/env python3
"""V4F: economical paired SVD ablation and open-set rejection.
SP recent only. V4E tests are now DEV, never new TEST.
No production assignment, no output containing individual references.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,fcntl,hashlib,json,warnings,time
from pathlib import Path
from types import SimpleNamespace
import numpy as np,pandas as pd,duckdb,joblib
from sklearn.ensemble import RandomForestClassifier,ExtraTreesClassifier,HistGradientBoostingClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.decomposition import TruncatedSVD
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v4e_shift as e
d=e.d;b=e.b;v=e.v;need=e.need;st=e.st;sha=e.sha;log=e.log
E_SHA='c7801d786182f2c97fb26d4511836800c674718e9c6da12b10511052e86609cc'
FIT=('FIT_A','FIT_B','FIT_C')
GATE=('GATE','BRIDGE','HIST','LATE_TRAIN')
CAL=('CAL','LATE_CAL')
RANK=('RF','ET','HGB','ENS')
REPS=('RAW','SVD')
GATES=('RF','HGB','OPEN','MIN')
SV=['svd_cos32','svd_cos64','svd_cos128','svd_available']
DIMS=(32,64,128)
RULES=('ALL','DUAL','CLINICAL','UNIQUE','STRONG','POOL8')
def verify():
    e.verify_modules();need(sha(e.__file__)==E_SHA,'V4E module mismatch')
def model(kind,a,rank=False):
    if kind=='RF':return RandomForestClassifier(n_estimators=100,max_depth=20,min_samples_leaf=3 if rank else 4,
        max_features=.65,n_jobs=a.ml_threads,random_state=36226)
    if kind=='ET':return ExtraTreesClassifier(n_estimators=100,max_depth=22,min_samples_leaf=3,
        max_features=.75,n_jobs=a.ml_threads,random_state=36226)
    if kind=='HGB':return HistGradientBoostingClassifier(max_iter=160 if rank else 210,learning_rate=.06,
        max_leaf_nodes=31,min_samples_leaf=30 if rank else 45,l2_regularization=4,
        early_stopping=False,random_state=36226)
    raise ValueError(kind)
def asx(p,cols):return np.nan_to_num(p[cols].to_numpy(np.float32),nan=-1.,posinf=-1.,neginf=-1.)
class Rank:
    def __init__(self,models):self.models=models
    def predict_proba(self,x):
        x=np.nan_to_num(x,nan=-1.,posinf=-1.,neginf=-1.)
        s=np.mean([m.predict_proba(x)[:,1] for m in self.models],axis=0)
        return np.column_stack([1-s,s])
def doc(row):
    tok=[]
    for f,x in zip(b.FIELDS,row):
        if x is None or isinstance(x,float):continue
        for z in x:
            if z is not None:tok.append(f+'='+str(z).replace(' ','_'))
    return ' '.join(sorted(set(tok)))
def profile_paths(a,plan):
    aps=b.episodes(a.v2,plan['anchor'],'SP')
    if plan['target']==e.HIST:
        tps=[a.v4e/'private_test'/'history'/f'ep_SP_{j:02d}'/'episodios.parquet' for j in range(v.EP_SHARDS)]
    else:tps=b.episodes(a.v2,plan['target'],'SP')
    for f in aps+tps:
        if f.is_relative_to(a.v2):b.checked(a.v2,f)
        else:
            mark=e.loadj(f.parent/'done.json');need(st(f)[1:]==mark['files'][f.name],'history source mismatch')
            b.verify(mark['fingerprint']['sources'])
    return aps,tps
def docs(db,a,plan,p,t):
    aps,tps=profile_paths(a,plan)
    # Only existing scored candidate refs; no new blocking route or raw CNS/CEP.
    db.register('f_refs',p[['ref']].drop_duplicates())
    db.register('f_eids',t[['eid']].drop_duplicates())
    fields=','.join('x.'+f for f in b.FIELDS)
    try:
        q=db.execute(f"""SELECT x.eid,{fields} FROM {b.pq(tps)} x JOIN f_eids y USING(eid)""").fetchdf()
        r=db.execute(f"""SELECT x.ref,{fields} FROM {b.pq(aps)} x JOIN f_refs y USING(ref)
            QUALIFY row_number() OVER(PARTITION BY x.ref ORDER BY x.m1 DESC,x.eid)=1""").fetchdf()
    finally:
        db.unregister('f_refs');db.unregister('f_eids')
    need(q.eid.is_unique and r.ref.is_unique and len(q)==len(t) and len(r)==p.ref.nunique(),'profile coverage')
    return q,r
def texts(df):return [doc(row) for row in df[list(b.FIELDS)].itertuples(index=False,name=None)]
def fit_svd(a,blocks,plans):
    path=a.output/'private'/'svd.joblib';mark=path.with_suffix('.json')
    if mark.exists():
        j=e.loadj(mark);need(j['manifest']==a.msha and sha(path)==j['sha256'],'SVD checkpoint');return joblib.load(path)
    ds=[];db=b.connect(a,a.output/'spill')
    try:
        for z in FIT:
            p,t,_=d.load(db,blocks[z],True);q,r=docs(db,a,plans[z],p,t)
            # Bounded training-only vocabulary and SVD; no target labels in text.
            ds+=texts(q.sample(min(len(q),15000),random_state=36226))
            ds+=texts(r.sample(min(len(r),25000),random_state=36226))
            del p,t,q,r
    finally:db.close()
    vec=TfidfVectorizer(tokenizer=str.split,token_pattern=None,lowercase=False,min_df=2,
                        max_features=40000,dtype=np.float32,sublinear_tf=True)
    x=vec.fit_transform(ds);n=min(128,x.shape[0]-1,x.shape[1]-1)
    need(n>=32,'insufficient SVD vocabulary')
    with threadpool_limits(limits=a.ml_threads):svd=TruncatedSVD(n_components=n,n_iter=5,random_state=36226).fit(x)
    obj={'vec':vec,'svd':svd,'n':n};e.dump(path,obj)
    e.atomic(mark,{'manifest':a.msha,'sha256':sha(path),'documents':len(ds),'vocabulary':x.shape[1],'components':n})
    log('SVD FIT',len(ds),x.shape[1],n);return obj
def transform(obj,documents):
    vec=obj['vec'];svd=obj['svd'];out=[]
    for i in range(0,len(documents),4000):
        x=vec.transform(documents[i:i+4000]);out.append(svd.transform(x).astype(np.float32))
    return np.concatenate(out) if out else np.empty((0,obj['n']),np.float32)
def similarities(p,q,r,obj):
    # Compute cosine only on already materialized pairs, chunked.
    qv=transform(obj,texts(q));rv=transform(obj,texts(r))
    qi=q.set_index('eid').index.get_indexer(p.eid);ri=r.set_index('ref').index.get_indexer(p.ref)
    need((qi>=0).all() and (ri>=0).all(),'SVD profile missing')
    available=(np.linalg.norm(qv,axis=1)[qi]>1.e-8)&(np.linalg.norm(rv,axis=1)[ri]>1.e-8)
    for n,col in zip(DIMS,SV[:3]):
        x=qv[:,:min(n,obj['n'])];y=rv[:,:min(n,obj['n'])]
        xn=np.linalg.norm(x,axis=1);yn=np.linalg.norm(y,axis=1)
        s=np.full(len(p),-1.,np.float32)
        for i in range(0,len(p),50000):
            u=qi[i:i+50000];w=ri[i:i+50000];den=xn[u]*yn[w]
            num=(x[u]*y[w]).sum(axis=1);s[i:i+len(u)]=np.divide(num,den,out=np.full(len(u),-1.,np.float32),where=den>1.e-8).clip(-1,1)
        p[col]=s
    p['svd_available']=available.astype(np.float32)
    return p
def load_block(a,db,name,block,plan,svd):
    p,t,cols=d.load(db,block,True)
    p=p.sort_values(['eid','ref'],kind='stable').reset_index(drop=True)
    f=a.output/'private'/f'svd_{name}.joblib';mark=f.with_suffix('.json')
    fp={'manifest':a.msha,'sources':[st(block[i]) for i in (0,1,3)],'svd':sha(a.output/'private'/'svd.joblib')}
    if mark.exists():
        j=e.loadj(mark);need(j['fingerprint']==fp and sha(f)==j['sha256'],'SVD feature checkpoint')
        x=joblib.load(f)
        need(x[['eid','ref']].equals(p[['eid','ref']]),'SVD pair order changed')
        for c in SV:p[c]=x[c]
    else:
        q,r=docs(db,a,plan,p,t)
        with threadpool_limits(limits=a.ml_threads):p=similarities(p,q,r,svd)
        e.dump(f,p[['eid','ref']+SV]);e.atomic(mark,{'fingerprint':fp,'sha256':sha(f)})
        log('SVD SCORED',name,len(p))
    return p,t,cols
def rank_fit(a,blocks,plans,svd):
    folder=a.output/'private';path=folder/'ranks.joblib';mark=path.with_suffix('.json')
    if mark.exists():
        j=e.loadj(mark);need(j['manifest']==a.msha and sha(path)==j['sha256'],'rank checkpoint')
        return joblib.load(path)
    xs=[];ys=[];ws=[];cols=None;db=b.connect(a,a.output/'spill')
    try:
        for z in FIT:
            p,t,fs=load_block(a,db,z,blocks[z],plans[z],svd)
            need(cols is None or cols==fs,'rank feature mismatch');cols=fs
            # Same positive and hard-negative training pairs for RAW and SVD.
            neg=p[p.y==0].copy();neg['_route']=neg[['base_rank','cep_rank']].min(axis=1)
            neg=neg.sort_values(['eid','_route','ref']).groupby('eid',sort=False).head(a.negatives)
            fit=pd.concat([p[p.y==1],neg],ignore_index=True)
            n=(1-fit.y).groupby(fit.eid).transform('sum').to_numpy()
            xs.append(asx(fit,cols+SV));ys.append(fit.y.to_numpy(np.int8))
            ws.append(np.where(fit.y==1,1.,3./np.maximum(n,1)))
            del p,t,neg,fit
    finally:db.close()
    X=np.concatenate(xs);Y=np.concatenate(ys);W=np.concatenate(ws);del xs,ys,ws
    need(Y.sum()>=100 and (Y==0).sum()>=100,'rank labels insufficient')
    obj={}
    for rep in REPS:
        xx=X if rep=='SVD' else X[:,:len(cols)]
        fs=cols+SV if rep=='SVD' else cols
        models={}
        for kind in RANK[:3]:
            log('RANK FIT',rep,kind,len(Y));m=model(kind,a,True)
            with threadpool_limits(limits=a.ml_threads):m.fit(xx,Y,sample_weight=W)
            models[kind]=Rank([m])
        models['ENS']=Rank([models[k].models[0] for k in RANK[:3]])
        obj[rep]={'models':models,'cols':fs}
    e.dump(path,obj);e.atomic(mark,{'manifest':a.msha,'sha256':sha(path)})
    return obj
def score_frame(a,p,t,cols,m):
    with warnings.catch_warnings(),threadpool_limits(limits=a.ml_threads):
        warnings.simplefilter('ignore',pd.errors.PerformanceWarning)
        r,meta,pp=d.c4.target_scores(p,t,cols,m)
    r=r.copy().set_index('eid')
    rules={'comp_precise':(pp.cep_overlap_n>0)&(pp.birth_gap==0)&(pp.sex_match==1),
        'comp_clinical':(pp.cep_overlap_n>0)&(pp.birth_gap==0)&(pp.last_meds_j>=.5)&(pp.last_cids_j>=.5),
        'comp_dual':(pp.base_present==1)&(pp.cep_present==1)}
    for k,w in rules.items():
        r[k]=w.groupby(pp.eid).sum().reindex(r.index).fillna(0);meta.append(k)
    r['clinical_top']=((r.top_cep_overlap_n>0)&(r.top_birth_gap==0)&(r.top_last_meds_j>=.5)&(r.top_last_cids_j>=.5)).astype(int)
    return r.reset_index(),meta+['clinical_top']
def score_all(a,p,t,ranks):
    out={}
    for rep,obj in ranks.items():
        frames={k:score_frame(a,p,t,obj['cols'],m) for k,m in obj['models'].items()}
        r,meta=frames['ENS'];idx=r.set_index('eid');votes=np.zeros(len(idx),np.int8)
        for k in RANK[:3]:
            z=frames[k][0].set_index('eid').reindex(idx.index)
            votes+=(idx.best_ref.notna()&idx.best_ref.eq(z.best_ref).fillna(False)).to_numpy(np.int8)
        idx['rank_agree']=votes;frames['ENS']=(idx.reset_index(),meta+['rank_agree'])
        out[rep]=frames
    return out
def dev_frames(a,blocks,plans,svd,ranks):
    out={r:{k:{} for k in RANK} for r in REPS};meta={}
    db=b.connect(a,a.output/'spill')
    try:
      for z in ('GATE','CAL','BRIDGE','HIST','LATE'):
        path=a.output/'private'/f'scores_{z}.joblib';mark=path.with_suffix('.json')
        if mark.exists():
            j=e.loadj(mark);need(j['manifest']==a.msha and sha(path)==j['sha256'],'score checkpoint');f=joblib.load(path)
        else:
            p,t,_=load_block(a,db,z,blocks[z],plans[z],svd)
            f=score_all(a,p,t,ranks);e.dump(path,f);e.atomic(mark,{'manifest':a.msha,'sha256':sha(path)})
            del p,t;log('SCORED',z)
        for rep in REPS:
          for k in RANK:
            frame,m=f[rep][k];key=(rep,k)
            need(key not in meta or meta[key]==m,'meta mismatch');meta[key]=m
            if z=='LATE':
                # The V4E LATE test is consumed. Disjoint, deterministic
                # patient-level halves now serve GATE and CAL, never TEST.
                split=frame.truth.map(lambda s:int(hashlib.sha256(('v4f_late:'+str(s)).encode()).hexdigest()[:8],16)%2==0)
                for zz,mask in [('LATE_TRAIN',split),('LATE_CAL',~split)]:
                    out[rep][k][zz]=frame[mask].copy().assign(scenario=zz)
            else:out[rep][k][z]=frame.assign(scenario=z)
        del f
    finally:db.close()
    return out,meta
def gate_fit(a,t,meta,kind):
    t=t[t.best_ref.notna()];X=asx(t,meta);y=t.top_correct.to_numpy(np.int8);known=t.known.to_numpy(bool)
    need(y.sum()>=100 and (y==0).sum()>=100,'gate labels insufficient')
    # Real absence is overrepresented in failures; upweight all unknowns.
    w=np.where(known,1.,8.)
    with threadpool_limits(limits=a.ml_threads):
        if kind=='OPEN':
            need(known.sum()>=100 and (~known).sum()>=100 and (y[known]==0).sum()>=50,'open gate labels')
            return (model('HGB',a).fit(X,known.astype(int),sample_weight=w),
                    model('HGB',a).fit(X[known],y[known]))
        return (model(kind,a).fit(X,y,sample_weight=w),)
def gate_prob(a,t,meta,kind,m):
    if kind=='MIN':
        return np.minimum.reduce([gate_prob(a,t,meta,k,x) for k,x in m.items()])
    z=np.full(len(t),np.nan);sel=t.best_ref.notna().to_numpy()
    if not sel.any():return z
    X=asx(t.loc[sel],meta)
    with threadpool_limits(limits=a.ml_threads):
        pr=m[0].predict_proba(X)[:,1]
        if kind=='OPEN':pr*=m[1].predict_proba(X)[:,1]
    z[sel]=pr;return z
def gates_cv(a,g,meta):
    result={k:np.full(len(g),np.nan) for k in GATES[:3]};fold=np.full(len(g),-1)
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(g,groups=g.truth)):
        need(set(g.truth.iloc[tr]).isdisjoint(g.truth.iloc[va]),'fold overlap')
        for k in GATES[:3]:
            m=gate_fit(a,g.iloc[tr],meta,k);result[k][va]=gate_prob(a,g.iloc[va],meta,k,m)
        fold[va]=i;log('FOLD',i,len(tr),len(va))
    need((fold>=0).all(),'incomplete CV')
    result['MIN']=np.minimum.reduce([result[k] for k in GATES[:3]])
    models={k:gate_fit(a,g,meta,k) for k in GATES[:3]}
    models['MIN']={k:models[k] for k in GATES[:3]}
    return result,models,fold
def mask_rule(t,p):
    k='CONSENSUS' if p['rank']=='ENS' else p['rank']
    rule=p['rule']
    base=e.rule_mask(t,'RECENT','STRONG' if rule.startswith('SVD') else rule,k)
    if rule.startswith('SVD'):base &= t.top_svd_available.eq(1).to_numpy()&(t.top_svd_cos64.to_numpy()>=float(rule[3:]))
    return base
def accept(t,p):
    return mask_rule(t,p)&(t.score.to_numpy()>=p['pair_min'])&(t.margin.to_numpy()>=p['margin_min'])&(t.rejector_score.to_numpy()>=p['gate_min'])
def evals(fr,p):return {z:e.Eval(t).metrics(accept(t,p)) for z,t in fr.items()}
def search_oof(g,rep,rank,kind):
    ts={z:g[g.scenario==z].copy() for z in GATE};eng={z:e.Eval(t) for z,t in ts.items()}
    rules=RULES+('VOTE3',) if rank=='ENS' else RULES
    if rep=='SVD':rules+=('SVD0.7','SVD0.9','SVD0.97')
    arr={z:(t.score.to_numpy(),t.margin.to_numpy(),t.rejector_score.to_numpy()) for z,t in ts.items()}
    best=[];per={};nt=passed=0
    for rule in rules:
        seed={'uf':'SP','scope':'RECENT','rank':rank,'representation':rep,'gate':kind,'rule':rule}
        base={z:mask_rule(ts[z],seed) for z in ts}
        for pair in (.5,.8,.95,.99):
         for margin in (.02,.1,.3,.55):
          for gate in (.5,.8,.95,.98,.99,.995,.998,.999,.9995,.9999,.99995):
            nt+=1;m={z:base[z]&(arr[z][0]>=pair)&(arr[z][1]>=margin)&(arr[z][2]>=gate) for z in ts}
            prior=[eng[z].project(m[z]) for z in ts]
            if not all(x[0] for x in prior) and rule in per and per[rule][0][0]:continue
            ms={z:eng[z].metrics(m[z]) for z in ts};ok=all(x['pass'] for x in ms.values())
            nq=sum(x['correct'] for x in ms.values());quality=e.qmetric(ms)
            key=(ok,nq if ok else quality,quality,nq);passed+=int(ok)
            p={**seed,'pair_min':pair,'margin_min':margin,'gate_min':gate};row=(key,p,ms)
            if rule not in per or key>per[rule][0]:per[rule]=row
            if len(best)<3 or key>best[-1][0]:best=sorted(best+[row],key=lambda x:x[0],reverse=True)[:3]
    chosen=[];seen=set()
    for x in best+list(per.values()):
        key=json.dumps(x[1],sort_keys=True)
        if key not in seen:chosen.append(x);seen.add(key)
    return chosen,{'representation':rep,'rank':rank,'gate':kind,'grid':nt,'oof_pass':passed}
def run_dev(a,frames,meta):
    rows=[];grids=[];winning=None;closest=None
    for rep in REPS:
      for rank in RANK:
        log('REJECTORS',rep,rank);base=a.output/'private'/f'gate_{rep}_{rank}.joblib';mark=base.with_suffix('.json')
        m=meta[rep,rank];g=pd.concat([frames[rep][rank][z] for z in GATE],ignore_index=True)
        if mark.exists():
            j=e.loadj(mark);need(j['manifest']==a.msha and sha(base)==j['sha256'],'gate checkpoint');obj=joblib.load(base)
        else:
            prob,models,fold=gates_cv(a,g,m);obj={'prob':prob,'models':models,'fold':fold,'meta':m}
            e.dump(base,obj);e.atomic(mark,{'manifest':a.msha,'sha256':sha(base)})
        for k in GATES:
            oof=g.assign(rejector_score=obj['prob'][k],fold=obj['fold'])
            selected,grid=search_oof(oof,rep,rank,k);grids.append(grid)
            cf={z:frames[rep][rank][z].assign(rejector_score=gate_prob(a,frames[rep][rank][z],m,k,obj['models'][k])) for z in CAL}
            for key,p,om in selected:
                cm=evals(cf,p);ok=bool(key[0] and all(x['pass'] for x in cm.values()))
                row={'policy':p,'oof':om,'cal':cm,'pass':ok}
                rows.append({**p,'pass':ok,'oof_json':json.dumps(om,sort_keys=True),'cal_json':json.dumps(cm,sort_keys=True)})
                quality=min(e.qmetric(om),e.qmetric(cm));n=cm['LATE_CAL']['correct']
                if closest is None or (quality,n)>closest[0]:closest=((quality,n),row)
                if ok and (winning is None or n>winning[0]):
                    path=a.output/'private'/'winner.joblib';e.dump(path,{'policy':p,'gate':obj['models'][k],'meta':m})
                    winning=(n,row,str(path),sha(path))
                    fold_rows=[]
                    for z in GATE:
                        for fi in range(5):
                            tt=oof[(oof.scenario==z)&(oof.fold==fi)]
                            mm=e.Eval(tt).metrics(accept(tt,p))
                            fold_rows.append({'scenario':z,'fold':fi,'representation':rep,'rank':rank,'gate':k,
                            **{key:value for key,value in mm.items() if key!='shift'},'ppv05':mm['shift']['ppv']['0.05']})
                    b.save_tsv(a.output/'folds.tsv',fold_rows)
                    log('DEV PASS',rep,rank,k,n)
            b.save_tsv(a.output/'experimentos.tsv',rows);b.save_tsv(a.output/'grade.tsv',grids)
        del obj,g
    return {'qualified':winning is not None,'winner':winning[1] if winning else None,
        'model':winning[2] if winning else None,'model_sha256':winning[3] if winning else None,
        'closest':closest[1],'experiments':len(rows)}
def source_blocks(a):
    u='SP';idx=a.oldfreeze['blocks'][u];bs=d.dec_blocks(idx);plans={}
    for z in FIT+('GATE','CAL'):plans[z]=d.custom_plan(a.plans,u,z)[0]
    proto=e.test_protocol(a.plans,u)
    for z in ('BRIDGE','HIST','LATE'):
        x=a.v4e/'private_test'/f'SP_{z}_RECENT';v4=x/'v4';v3=x/'v3'
        j=e.loadj(v4/'done.json');f=v4/'features.parquet';t=v4/'targets.parquet';p=v3/'pairs.parquet'
        need(all(st(q)[1:]==j['files'][q.name] for q in (f,t)),'V4E test cache changed')
        b.verify(j['fingerprint']['sources'])
        jp=e.loadj(v3/'done.json');need(st(p)[1:]==jp['files'][p.name],'V4E pairs changed')
        b.verify(jp['fingerprint']['sources'])
        bs[z]=(f,t,j['features'],p);plans[z]=proto[z]['RECENT']
    return {z:bs[z] for z in FIT+('GATE','CAL','BRIDGE','HIST','LATE')},plans
def reserve(a,plan):
    # Before any fit, freeze fresh group-only sample. Previous V4E targets and
    # observed candidates are now DEV and excluded, even as negative examples.
    out=a.output/'private_test';out.mkdir(exist_ok=True,mode=0o700);path=out/'SP_sample.parquet';mark=out/'reserve.json'
    src=e.exposed_sources(a,a.oldfreeze)
    j=e.loadj(a.v4e/'private_test'/'reserve.json');b.verify(j['samples'])
    src += [Path(x[0]) for x in j['samples']]
    src += sorted((a.v4e/'private_test').glob('*/v4/features.parquet'))
    src=list(dict.fromkeys(src))
    ep=b.episodes(a.v2,plan['target'],'SP');au=b.audits(a.v2,plan['target'])
    anc=b.episodes(a.v2,plan['anchor'],'SP');ga=b.audits(a.v2,plan['anchor'])
    ss=[st(x) for x in src]+[b.checked(a.v2,x) for x in ep+au+anc+ga]
    fp={'manifest':a.msha,'sources':ss,'groups':a.test_groups}
    if mark.exists():
        r=e.loadj(mark);need(r['fingerprint']==fp and st(path)==r['sample'],'reserve changed');return r
    c=b.connect(a,out/'spill')
    try:
        c.execute('CREATE TEMP TABLE exposed AS SELECT DISTINCT ref FROM '+b.pq(src)+' WHERE ref IS NOT NULL')
        c.execute(f"""CREATE TEMP VIEW elig AS SELECT x.eid,x.ref FROM {b.pq(ep)} x
          JOIN {b.pq(au)} g USING(ref) WHERE g.ok AND NOT EXISTS(SELECT 1 FROM exposed e WHERE e.ref=x.ref)""")
        c.execute(f"""CREATE TEMP TABLE selected_ref AS SELECT ref FROM elig GROUP BY ref
           ORDER BY hash('v4f_new_holdout:'||ref),ref LIMIT {int(a.test_groups)}""")
        b.copy(c,path,"""SELECT x.eid,x.ref FROM elig x JOIN selected_ref USING(ref)
          QUALIFY row_number() OVER(PARTITION BY ref ORDER BY hash('v4f_episode:'||eid),eid)=1""")
        n,ng=c.execute('SELECT count(*),count(DISTINCT ref) FROM '+b.pq([path])).fetchone()
        need(n==ng,'duplicate holdout')
        need(c.execute('SELECT count(*) FROM '+b.pq([path])+' JOIN exposed USING(ref)').fetchone()[0]==0,'holdout overlap')
        # Inventory only: reference present before blocking and open-set mask.
        # This is not a performance test and never enters training or selection.
        kn=c.execute(f'''SELECT count(DISTINCT s.ref) FROM {b.pq([path])} s
            JOIN {b.pq(anc)} x USING(ref) JOIN {b.pq(ga)} g USING(ref)
            WHERE g.ok AND hash('v3_open:'||s.ref)%5<>0''').fetchone()[0]
        b.verify(ss);r={'fingerprint':fp,'sample':st(path),'groups':int(ng),
            'known_possible':int(kn),'unknown_possible':int(ng-kn)}
        e.atomic(mark,r);log('FRESH SP',ng,'known_possible',kn,'unknown_possible',ng-kn);return r
    finally:c.close()
def sidecars(a,plan):
    import hashlib
    root=a.v4b/'sidecar';late=a.v4e/'private_test'/'sidecar'
    key=(a.v4b/'.cep_secret').read_text();keysha=hashlib.sha256(key.encode()).hexdigest();out={}
    for m in sorted(set(b.months(plan['anchor'])+b.months(plan['target']))):
        for rr in (root,late):
            f=rr/f'SP_{m}.parquet';mark=rr/f'SP_{m}.json'
            if f.exists() and mark.exists():
                j=e.loadj(mark);need(j['fingerprint']['key_sha256']==keysha and j['fingerprint']['code_sha256']==d.PIN['b'] and st(f)[1]==j['size'],'CEP invalid')
                b.verify(j['fingerprint']['sources']);out[m]=f;break
        need(m in out,'missing V4E CEP cache '+m)
    return out
def test(a,policy,r,plan,ranks,svd):
    if not policy['qualified']:return {'status':'NO_DEV_POLICY','test_consumed':False}
    if min(r['known_possible'],r['unknown_possible'])<400:return {'status':'INSUFFICIENT_FRESH_GROUPS','test_consumed':False,'groups':r['groups']}
    path=Path(policy['model']);need(sha(path)==policy['model_sha256'],'frozen model changed')
    m=joblib.load(path);p=m['policy'];sample=Path(r['sample'][0])
    out=a.output/'private_test'/'LATE';out.mkdir(exist_ok=True,mode=0o700);vd=out/'v3'
    held=a.v3/'private'/'reserve'/'heldout.parquet'
    d.pair_v3(a,plan,sample,held,vd,False)
    block=(*d.augment(a,plan,sample,held,vd,sidecars(a,plan),out/'v4',r['groups'],False),vd/'pairs.parquet')
    db=b.connect(a,out/'spill')
    try:
        pairs,t,_=load_block(a,db,'FRESH_LATE',block,plan,svd)
        # Only selected representation/model scored; ensemble needs rank votes.
        obj=ranks[p['representation']]
        if p['rank']=='ENS':
            f=score_all(a,pairs,t,{p['representation']:obj});t,meta=f[p['representation']]['ENS']
        else:t,meta=score_frame(a,pairs,t,obj['cols'],obj['models'][p['rank']])
    finally:db.close()
    need(meta==m['meta'],'TEST meta changed');t['rejector_score']=gate_prob(a,t,meta,p['gate'],m['gate'])
    result=e.Eval(t).metrics(accept(t,p))
    return {'status':'PASS' if result['pass'] else 'FAIL','test_consumed':True,'groups':r['groups'],
         'metrics':result,'production_authorized':False,'target':plan['target']}
def selftest():
    rng=np.random.default_rng(41);n=1600
    q=pd.DataFrame({'eid':['e'+str(i) for i in range(100)]})
    r=pd.DataFrame({'ref':['r'+str(i) for i in range(100)]})
    for f in b.FIELDS:
        q[f]=[[f+str(i%36),f+str(i%21)] for i in range(100)]
        r[f]=q[f].copy()
    vec=TfidfVectorizer(tokenizer=str.split,token_pattern=None,lowercase=False,dtype=np.float32)
    x=vec.fit_transform(texts(q));svd=TruncatedSVD(n_components=32,random_state=41).fit(x)
    p=pd.DataFrame({'eid':q.eid,'ref':r.ref});p=similarities(p,q,r,{'vec':vec,'svd':svd,'n':32})
    need(np.allclose(p.svd_cos32,1.,atol=1e-5),'cosine fixture')
    a=SimpleNamespace(ml_threads=1);X=rng.random((n,4));y=(X[:,0]>.5).astype(int)
    ms=[model(k,a,True).fit(X,y) for k in RANK[:3]]
    need(Rank(ms).predict_proba(X).shape==(n,2),'ensemble fixture')
    # Explicit unknown gate: all targets distinct, grouped OOF.
    known=np.arange(n)<900;good=known&(np.arange(n)%7!=0)
    t=pd.DataFrame(dict(eid=['e'+str(i) for i in range(n)],truth=['g'+str(i) for i in range(n)],
        best_ref=np.where(good,['g'+str(i) for i in range(n)],'x'),known=known,top_correct=good,
        score=np.where(good,.99,.1),margin=.5,ncand=1,cep_n=1,union_n=1,top_sex_match=1,top_gap_months=3,
        dual_top=1,cep_birth_top=1,clinical_top=1,comp_precise=1,comp_clinical=1,
        top_last_regimens_j=1.,top_last_dose_patterns_j=1.,unknown_reason=np.where(known,'KNOWN','NATURAL')))
    # Real CV helpers and projection, no real data.
    pp,mm,fold=gates_cv(a,t,['score','margin']);need(np.isfinite(pp['MIN']).all(),'CV fixture')
    need(e.Eval(t).metrics(good)['pass'],'projection fixture')
    log('SELFTEST_OK: TFIDF/SVD/cosine, RF/ET/HGB ensemble, grouped open-set CV, strict metric')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--lake-root',default='/dados/abertos/suslabx')
    ap.add_argument('--output',type=Path);ap.add_argument('--memory',default='24GB')
    ap.add_argument('--ml-threads',type=int,default=4);ap.add_argument('--test-groups',type=int,default=30000)
    ap.add_argument('--negatives',type=int,default=8);ap.add_argument('--self-test',action='store_true')
    ap.add_argument('--dev-if-no-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);verify()
    if a.self_test:selftest();return
    need(a.output and 1<=a.ml_threads<=8 and 800<=a.test_groups<=40000 and 2<=a.negatives<=16,'configuration')
    root=Path(a.lake_root)/'state'/'identity'
    for k,n in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),
        ('v4b','pid_v4b_dev_20261218'),('v4c','pid_v4c_dev_20261220'),('v4d','pid_v4d_20261220'),('v4e','pid_v4e_20261221')]:
        setattr(a,k,root/n)
    need(all(a.output.resolve()!=getattr(a,k).resolve() for k in ('v2','v3','v4b','v4c','v4d','v4e')),'new output required')
    j=e.loadj(a.v4e/'status.json');need(j['status']=='V4E_COMPLETE' and j['production_assignments']==0 and
        j['test']['test_consumed'] and all(x['status']=='FAIL' for x in j['test']['results'] if x['uf']=='SP'),'unexpected prior result')
    a.oldfreeze=e.loadj(a.v4d/'freeze.json');b.verify(a.oldfreeze['block_stats'])
    mf=e.loadj(a.v4d/'manifest.json');me=e.loadj(a.v4e/'manifest.json')
    need(me['code']==E_SHA and me['v4d_freeze']==sha(a.v4d/'freeze.json') and mf['code']==e.D_SHA,'upstream code')
    for k in ('v2','v3','v4b','v4c'):
        p=getattr(a,k);need(mf['sources'][p.name]==sha(p/'manifest.json'),'upstream provenance')
    cfg=e.loadj(a.v3/'manifest.json')['config'];a.plans=cfg['plans']
    a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    (a.output/'private').mkdir(exist_ok=True,mode=0o700)
    with (a.v4e/'.lock').open('rb') as src,(a.output/'.lock').open('a') as lock:
        fcntl.flock(src,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        blocks,plans=source_blocks(a);plan=plans['LATE']
        fp={'code':sha(__file__),'v4e_status':sha(a.v4e/'status.json'),'v4d_freeze':sha(a.v4d/'freeze.json'),
            'sources':[st(x[i]) for x in blocks.values() for i in (0,1,3)],'test_groups':a.test_groups,
            'negatives':a.negatives,'ml_threads':a.ml_threads,'duckdb':duckdb.__version__,'numpy':np.__version__,
            'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        m=a.output/'manifest.json'
        if m.exists():need(e.loadj(m)==fp,'manifest changed')
        else:e.atomic(m,fp)
        a.msha=sha(m)
        r=reserve(a,plan)
        if min(r['known_possible'],r['unknown_possible'])<400 and not a.dev_if_no_test:
            e.atomic(a.output/'status.json',{'status':'V4F_NO_FRESH_TEST','groups':r['groups'],
                'known_possible':r['known_possible'],'unknown_possible':r['unknown_possible'],'production_assignments':0})
            log('FINAL insufficient fresh SP groups');return
        # Check distinct supervised target identities across FIT/GATE/CAL,
        # with the new LATE split enforced in dev_frames below.
        db=b.connect(a,a.output/'spill')
        try:
            db.execute('CREATE TEMP TABLE guard(ref VARCHAR,role VARCHAR)')
            for z in FIT+('GATE','CAL','BRIDGE','HIST','LATE'):
                role='FIT' if z in FIT else 'CAL' if z=='CAL' else 'LATE' if z=='LATE' else 'GATE'
                db.execute(f"INSERT INTO guard SELECT DISTINCT truth,{b.q(role)} FROM {b.pq([blocks[z][1]])}").fetchall()
            need(db.execute('SELECT count(*) FROM (SELECT ref FROM guard GROUP BY ref HAVING count(DISTINCT role)>1)').fetchone()[0]==0,'DEV patient overlap')
            need(db.execute('SELECT count(*) FROM guard JOIN '+b.pq([Path(r['sample'][0])])+' USING(ref)').fetchone()[0]==0,'DEV/TEST patient overlap')
        finally:db.close()
        svd=fit_svd(a,blocks,plans);ranks=rank_fit(a,blocks,plans,svd)
        f=a.output/'freeze.json'
        if f.exists():
            z=e.loadj(f);need(z['manifest']==a.msha and z['rank_sha']==sha(a.output/'private'/'ranks.joblib') and z['svd_sha']==sha(a.output/'private'/'svd.joblib'),'frozen rank/SVD changed');pol=z['policy']
        else:
            frames,meta=dev_frames(a,blocks,plans,svd,ranks)
            pol=run_dev(a,frames,meta);del frames
            e.atomic(f,{'manifest':a.msha,'rank_sha':sha(a.output/'private'/'ranks.joblib'),'svd_sha':sha(a.output/'private'/'svd.joblib'),'policy':pol})
        ft=a.output/'test_result.json'
        if ft.exists():
            z=e.loadj(ft);need(z['freeze_sha']==sha(f),'test freeze changed');result=z['result']
        else:
            result=test(a,pol,r,plan,ranks,svd);e.atomic(ft,{'freeze_sha':sha(f),'result':result})
        e.atomic(a.output/'status.json',{'status':'V4F_COMPLETE','production_assignments':0,
          'qualification':{k:x for k,x in pol.items() if k not in ('model','model_sha256')},'fresh_groups':r['groups'],
          'test':result,'warning':'SP only, recent window; V4E tests consumed as DEV. SVD adds similarities to the fixed candidate set, no new retrieval. No automatic PID update.'})
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
