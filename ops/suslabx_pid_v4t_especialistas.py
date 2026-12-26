#!/usr/bin/env python3
"""V4T: GO/SP AM development only, cached candidate ranking and open-set specialists.
Never open V4R/V4S, hold_all or fresh reserve as targets. All reported metrics are
DEV, also when a mathematical confidence criterion passes. No PID assignment.
Five person-group folds for the new selector; GO upstream rankings are already
cross-fitted, not a fully nested evaluation. Audit is previously examined DEV.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'): os.environ[_k]='1'
import argparse, contextlib, csv, gc, hashlib, itertools, json, math, resource, time
from collections import Counter, defaultdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import joblib
import numpy as np
import pandas as pd
from scipy.stats import beta
from sklearn.decomposition import TruncatedSVD
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier, ExtraTreesClassifier
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

ROOT=Path('/dados/abertos/suslabx/state/identity')
PINS={'suslabx_pid_v4q_consolidacao.py':'c714111e372e93a3ca7eb02a0156140b8923148cff85b9d6a869a18bc0b8259d',
 'suslabx_pid_v4r_homologacao.py':'16c522b8d3b7ed06c19f2235836fb7c12ae35393524c513abea49c02fcf881b7',
 'suslabx_pid_v4l_seletor.py':'bd01d4fef9151d5249a67cf026a270daf3d6f7fe7b28a896a0b659e52bbadc8a'}
PC=('032_DIS','030_DM2','029_DM1','037_DPO','013_ASM','060_GLA','038_DRC','012_ARU',
    '057_EQZ','050_EPI','047_CRO','083_ICR','120_BIP','039_DAZ','044_PKS','079_REN','095_LES','107_PSO')
# Exploratory clinical groupings, not an alternative official PCDT taxonomy.
FAM={'METABOLIC':('032_DIS','030_DM2','029_DM1'),
     'RESPIRATORY':('037_DPO','013_ASM'),
     'RENAL':('038_DRC','079_REN'),
     'MUSCULOSKELETAL':('012_ARU','047_CRO','095_LES','107_PSO'),
     'NEUROPSY':('057_EQZ','050_EPI','120_BIP','039_DAZ','044_PKS'),
     'CARDIAC':('083_ICR',),'OPHTHALMIC':('060_GLA',)}
# id, feature representation, learner, natural/masked negative weight, open
# gate, specialist routing. Pairwise RAW/LAT comparisons use identical learner
# and weights; LAT keeps all raw attributes PLUS 32/64 latent components.
SPECS=[
 ('HGB_FULL','FULL','HGB',32,'DIRECT','NONE'),
 ('HGB_PC','PC','HGB',32,'DIRECT','NONE'),
 ('HGB_OPEN','PC','HGB',64,'OPEN','NONE'),
 ('HGB_NATURAL','PC','HGB',64,'NATURAL','NONE'),
 ('PC_LOCAL','PC','HGB',64,'DIRECT','PC'),
 ('FAM_LOCAL','PC','HGB',64,'DIRECT','FAM'),
 ('ET_PC','PC','ET',32,'DIRECT','NONE'),
 ('RF_PC','PC','RF',32,'DIRECT','NONE'),
 ('HGB_LAT32','LAT32','HGB',32,'DIRECT','NONE'),
 ('ET_LAT32','LAT32','ET',32,'DIRECT','NONE'),
 ('RF_LAT32','LAT32','RF',32,'DIRECT','NONE'),
 ('HGB_W128','PC','HGB',128,'DIRECT','NONE'),
 ('HGB_OPEN_LAT64','LAT64','HGB',64,'OPEN','NONE'),
 ('ET_OPEN','PC','ET',64,'OPEN','NONE'),
 ('RF_NATURAL','PC','RF',64,'NATURAL','NONE'),
 ('PC_LOCAL_OPEN','PC','HGB',64,'OPEN','PC'),
]
RAW_SP=[('RAWROUTE_HGB','PC','HGB',32,'DIRECT','NONE'),
        ('RAWROUTE_RF','PC','RF',32,'DIRECT','NONE'),
        ('RAWROUTE_ET','PC','ET',32,'DIRECT','NONE'),
        ('RAWROUTE_OPEN','PC','HGB',64,'OPEN','NONE')]
ENSEMBLES=[('ENS_RAW',('HGB_PC','ET_PC','RF_PC'),'MEAN'),
           ('ENS_LAT',('HGB_LAT32','ET_LAT32','RF_LAT32'),'MEAN'),
           ('ENS_SPECIAL',('PC_LOCAL','FAM_LOCAL','HGB_OPEN'),'MEAN'),
           ('ENS_REJECT_MIN',('HGB_OPEN','HGB_NATURAL','ET_OPEN'),'MIN'),
           ('ENS_ALL',('HGB_PC','ET_PC','RF_PC','PC_LOCAL','HGB_OPEN'),'MEAN')]
PRIORS=(.01,.02,.05,.10,.20)
ALPHA=.05/4
class BudgetStop(Exception): pass
def need(ok,msg):
    if not ok: raise RuntimeError(msg)
def log(*x): print(*x,flush=True)
def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for buf in iter(lambda:f.read(1024*1024),b''): h.update(buf)
    return h.hexdigest()
def readj(p): return json.loads(Path(p).read_text())
def atomic(p,obj):
    p=Path(p); tmp=p.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n'); os.replace(tmp,p)
def save_tsv(path,rows):
    if not rows:
        path.write_text('status\nNO_ROWS\n'); return
    fields=list(dict.fromkeys(k for row in rows for k in row))
    tmp=path.with_suffix('.tmp')
    with tmp.open('w',newline='') as f:
        w=csv.DictWriter(f,fields,delimiter='\t'); w.writeheader(); w.writerows(rows)
    os.replace(tmp,path)
def cache_read(a,path):
    mark=path.with_suffix('.json')
    if not mark.exists():return None
    x=readj(mark);need(x['manifest']==a.msha and x['sha256']==sha(path),'invalid T cache '+str(path))
    return joblib.load(path)
def cache_save(a,path,obj):
    tmp=path.with_suffix('.tmp');joblib.dump(obj,tmp,compress=3);os.replace(tmp,path)
    atomic(path.with_suffix('.json'),dict(manifest=a.msha,sha256=sha(path)))
def budget(a):
    if time.monotonic()-a.start >= a.budget_min*60: raise BudgetStop('TIME')
    avail=int(next(v.split()[1] for v in Path('/proc/meminfo').read_text().splitlines() if v.startswith('MemAvailable:')))/1024**2
    if avail<a.min_free_gib: raise BudgetStop('MEMORY_AVAILABLE')
    # Current RSS (peak is reported separately); do not confuse cached pages with free memory.
    rss=int(next(v.split()[1] for v in Path('/proc/self/status').read_text().splitlines() if v.startswith('VmRSS:')))/1024**2
    if rss>a.max_rss_gib: raise BudgetStop('RSS')
def status(a,state,**kw):
    atomic(a.output/'status.json',dict(status=state,uf=a.uf,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        peak_rss_gib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/2**20,2),
        production_assignments=0,test_consumed=False,independent_test_required=True,
        evaluation='EXPOSED_DEV_ONLY',**kw))
def cp(k,n,lower):
    # Vectorized exact one-sided binomial bounds; four simultaneous quantities.
    k,n=np.broadcast_arrays(np.asarray(k),np.asarray(n))
    z=np.zeros(k.shape,float) if lower else np.ones(k.shape,float)
    m=(n>0)&(k>0 if lower else k<n)
    z[m]=beta.ppf(ALPHA if lower else 1-ALPHA,k[m]+(0 if lower else 1),n[m]-k[m]+(1 if lower else 0))
    return z
def div(x,y):
    x,y=np.broadcast_arrays(np.asarray(x,float),np.asarray(y,float))
    return np.divide(x,y,out=np.zeros(x.shape,float),where=y>0)
def wilson(k,n):
    k,n=np.broadcast_arrays(np.asarray(k,float),np.asarray(n,float));p=div(k,n);d=np.maximum(1,n);z=1.959963984540054
    return np.where(n>0,np.maximum(0,(p+z*z/(2*d)-z*np.sqrt(np.maximum(0,p*(1-p)/d+z*z/(4*d*d))))/(1+z*z/d)),0.)
def metrics_counts(ck,wk,wn,wm,nk,nn,nm):
    ck,wk,wn,wm=np.broadcast_arrays(ck,wk,wn,wm)
    n=ck+wk+wn+wm;pr=div(ck,n);lo=wilson(ck,n)
    r=div(ck,nk);w=div(wk,nk);q=np.maximum(div(wn,nn),div(wm,nm))
    rl=cp(ck,nk,True);wh=cp(wk,nk,False);qu=np.maximum(cp(wn,nn,False),cp(wm,nm,False))
    out=dict(accepted=n,correct=ck,wrong_known=wk,wrong_unknown=wn+wm,wrong_natural=wn,wrong_masked=wm,
        precision=pr,ci95_lower=lo,recall=r,natural_fpr=div(wn,nn),masked_fpr=div(wm,nm),
        natural_fpr_upper=cp(wn,nn,False),masked_fpr_upper=cp(wm,nm,False),recall_lower=rl,wrong_known_upper=wh)
    for pi in PRIORS:
        key=f'{round(pi*100):02d}'
        out['projected_ppv_'+key]=div(pi*r,pi*(r+w)+(1-pi)*q) if min(nk,nn,nm)>0 else np.zeros(n.shape)
        out['projected_ppv_l95_'+key]=div(pi*rl,pi*(rl+wh)+(1-pi)*qu)
    basic=(n>=400)&(min(nk,nn,nm)>=400)&(pr>=.995)&(lo>=.99)
    out['strict_math']=basic&(out['projected_ppv_l95_05']>=.99)
    # Same point screen as previous experiments, no observed false match in UNKNOWN.
    out['dev_screen']=basic&(wn==0)&(wm==0)&(out['projected_ppv_05']>=.99)
    return out
def reasons(t):
    kn=t.known.to_numpy(bool);na=t.unknown_reason.eq('NATURAL').to_numpy();ma=t.unknown_reason.eq('MASKED').to_numpy()
    need(np.all(kn|na|ma) and not np.any(na&ma) and not np.any(kn&(na|ma)),'unknown reason grain')
    return kn,na,ma
def met(t,mask,correct):
    kn,na,ma=reasons(t);m=np.asarray(mask,bool);ok=np.asarray(correct,bool)
    need(len(m)==len(ok)==len(t) and not np.any(ok&~kn),'metric label')
    z=metrics_counts(int((m&kn&ok).sum()),int((m&kn&~ok).sum()),
                    int((m&na).sum()),int((m&ma).sum()),int(kn.sum()),int(na.sum()),int(ma.sum()))
    return dict(groups=len(t),known=int(kn.sum()),natural_unknown=int(na.sum()),masked_unknown=int(ma.sum()),
                **{k:(v.item() if isinstance(v,(np.generic,np.ndarray)) else v) for k,v in z.items()},strict_homologation=False)
def normalized_pc(x):
    if x is None or x is pd.NA or isinstance(x,(float,np.floating)):return ()
    if isinstance(x,str):return (x,) if x else ()
    return tuple(sorted(set(str(k) for k in x if k is not None)))
def pc_family(pc):return tuple(k for k,v in FAM.items() if set(pc)&set(v))
def pc_features(t):
    p=t.pcdts.tolist();f=[pc_family(x) for x in p]
    data=np.array([[len(x),len(y)]+[int(k in x) for k in PC]+[int(k in y) for k in FAM] for x,y in zip(p,f)],np.float32)
    return data,['PC_COUNT','FAMILY_COUNT']+['PC_'+k for k in PC]+['FAMILY_'+k for k in FAM]
def routing(t,which):
    mapped=set().union(*(set(x) for x in FAM.values()))
    values=t.pcdts.tolist() if which=='PC' else [pc_family(x) if set(x)<=mapped else () for x in t.pcdts]
    allowed=set(PC if which=='PC' else FAM)
    # One specialist only if unambiguous; multi-PCDT groups otherwise global.
    return np.array([x[0] if len(x)==1 and x[0] in allowed else '' for x in values],object)
def safe_features(names):
    bad={'eid','gid','ref','truth','top_ref','best_ref','known','unknown_reason','correct','top_correct','y','label','auth','cnspcn','cpf','pid','fold','scenario'}
    need(len(names)==len(set(names)) and not any(str(x).lower() in bad or str(x).lower().split('::')[-1] in bad for x in names),'forbidden/duplicate feature')
def make_data(t,c,X,names,baseline=None):
    t=t.copy().reset_index(drop=True);t['pcdts']=t.pcdts.map(normalized_pc)
    c=c.copy().reset_index(drop=True);X=np.asarray(X,np.float32)
    need(len(c)==len(X) and X.ndim==2 and X.shape[1]==len(names),'candidate matrix')
    safe_features(names);need(t.eid.notna().all() and t.truth.notna().all(),'null target')
    need(not t.duplicated(['scenario','truth']).any(),'duplicate target in scenario')
    ep=c.ep.to_numpy(np.int64);need(np.all((ep>=0)&(ep<len(t))) and not c.duplicated(['ep','ref']).any() and c.ref.notna().all(),'candidate grain')
    kn=t.known.to_numpy(bool)[ep]
    need(np.array_equal(c.good.to_numpy(bool),(c.ref.to_numpy()==t.truth.to_numpy()[ep])&kn),'candidate label consistency')
    if baseline is None:baseline=(np.zeros(len(t),bool),np.full(len(t),None,object),np.zeros(len(t),bool),np.zeros(len(t),bool))
    bm,br,bc,bv=baseline
    need(all(len(x)==len(t) for x in baseline) and not np.any(bm&bv) and not np.any(bm&~pd.notna(br)),'baseline grain')
    need(not np.any(bm&(bc!=((br==t.truth.to_numpy())&t.known.to_numpy(bool)))),'baseline truth')
    return dict(t=t,c=c,X=X,names=list(names),baseline=baseline)
def combine_data(parts):
    need(len(parts)>0,'no parts');names=parts[0]['names'];ts=[];cs=[];xx=[];off=0
    for x in parts:
        need(x['names']==names,'feature schema')
        ts.append(x['t']);cs.append(x['c'].assign(ep=x['c'].ep+off));xx.append(x['X']);off+=len(x['t'])
    base=tuple(np.concatenate([x['baseline'][i] for x in parts]) for i in range(4))
    return make_data(pd.concat(ts,ignore_index=True),pd.concat(cs,ignore_index=True),np.concatenate(xx),names,base)
def choose_episode(t,score,c):
    n=len(t);ep=c.ep.to_numpy(int);s=np.asarray(score,float);need(len(s)==len(c) and np.isfinite(s).all(),'candidate scores')
    order=np.lexsort((np.arange(len(c)),-s,ep));ee=ep[order]
    first=np.r_[True,ee[1:]!=ee[:-1]] if len(ee) else np.empty(0,bool);lead=order[first];ids=ep[lead]
    ref=np.full(n,None,object);good=np.zeros(n,bool);out=np.full(n,-1.,float);margin=np.zeros(n,float)
    ref[ids]=c.ref.to_numpy()[lead];good[ids]=c.good.to_numpy(bool)[lead];out[ids]=s[lead]
    nxt=np.flatnonzero(first)+1;nxt=nxt[nxt<len(order)];nxt=nxt[ee[nxt]==ee[nxt-1]]
    sec=np.zeros(n,float);sec[ee[nxt]]=s[order[nxt]];margin[ids]=s[lead]-sec[ids]
    selected=np.full(n,-1,int);selected[ids]=lead
    return dict(ref=ref,good=good,score=out,margin=margin,selected=selected)
def candidate_rule(D,ch,name):
    ix=ch['selected'];m=(ix>=0)&(ch['margin']>1e-10);j=np.maximum(0,ix);c=D['c']
    if not len(c):return np.zeros(len(ix),bool)
    if name=='ALL':return m
    if name=='SUP2':return m&(c.support.to_numpy()[j]>=2)
    if name=='SUP3':return m&(c.support.to_numpy()[j]>=3)
    if name=='CLINICAL':return m&c.clinical.to_numpy(bool)[j]
    if name=='UNIQUE':return m&c.unique.to_numpy(bool)[j]
    if name=='GAP2':return m&(c.gap.to_numpy(float)[j]<=2)
    if name=='POOL4':return m&(c.pool.to_numpy(float)[j]<=4)
    raise ValueError(name)
def priority(t):
    # All repeated people have one deterministic representative for pooled counts.
    # Prefer temporal late scenarios; separate scenario rows retain their own denominators.
    ranks={'LATE_TRAIN':0,'LATE_CAL':0,'BRIDGE':1,'CAL':2,'HIST':3,'FIT_C':4,'GATE':5,'FIT_B':6,'FIT_A':7}
    z=t.scenario.map(ranks).fillna(20).to_numpy(int)
    order=np.lexsort((np.arange(len(t)),z))
    keep=np.zeros(len(t),bool);keep[order[~t.truth.iloc[order].duplicated().to_numpy()]]=True
    return keep
def folds(t):
    if 'fold' in t:
        f=t.fold.to_numpy(int)
    else:f=np.array([int(hashlib.sha256(('v4t_group:'+str(v)).encode()).hexdigest()[:12],16)%5 for v in t.truth],int)
    need(set(f)==set(range(5)) and pd.DataFrame({'truth':t.truth,'fold':f}).groupby('truth').fold.nunique().max()==1,'group folds')
    return f
def feature_matrix(D,rep):
    X=D['X'];names=D['names']
    if rep!='FULL':
        ex,lab=pc_features(D['t']);X=np.column_stack([X,ex[D['c'].ep.to_numpy(int)]]).astype(np.float32,copy=False);names=names+lab
    safe_features(names);return X,names
def numeric(X):return np.nan_to_num(np.asarray(X,np.float32),nan=-1.,posinf=-1.,neginf=-1.)
def fit_transform(X,dim):
    z=numeric(X);sc=StandardScaler().fit(z);v=np.clip(sc.transform(z),-10,10).astype(np.float32)
    sv=TruncatedSVD(n_components=min(dim,v.shape[0]-1,v.shape[1]-1),n_iter=5,random_state=64251).fit(v)
    return sc,sv
def transform(X,tr):
    x=numeric(X)
    return x if tr is None else np.column_stack([x,tr[1].transform(np.clip(tr[0].transform(x),-10,10)).astype(np.float32)])
def factory(a,fam,seed):
    if fam=='HGB':return HistGradientBoostingClassifier(max_iter=180,learning_rate=.065,max_leaf_nodes=47,
        min_samples_leaf=35,l2_regularization=6,early_stopping=False,random_state=seed)
    cls=RandomForestClassifier if fam=='RF' else ExtraTreesClassifier
    return cls(n_estimators=a.trees,max_depth=19 if fam=='RF' else 22,min_samples_leaf=12,
        max_features=.45 if fam=='RF' else .65,n_jobs=a.ml_threads,random_state=seed)
def usable(y):return len(y)>0 and min(int(np.sum(y)),int(len(y)-np.sum(y)))>=30
def fit_binary(a,x,y,w,fam,seed):
    need(usable(y),'insufficient binary classes')
    return factory(a,fam,seed).fit(x,y.astype(np.int8),sample_weight=w)
def fit_pair(a,x,y,kn,why,w,spec,seed):
    _,_,fam,uw,gate,_=spec
    ww=w*np.where(kn,1.,np.where(why=='NATURAL',float(uw),float(uw)/2))
    if gate=='OPEN' and usable(kn) and usable(y[kn]):
        return dict(first=fit_binary(a,x,kn,ww,fam,seed),second=fit_binary(a,x[kn],y[kn],w[kn],fam,seed+1),type='PRODUCT')
    if gate=='NATURAL' and usable(why!='NATURAL'):
        # Explicit NATURAL rejector; second score also learns wrong-known and MASKED.
        direct=fit_binary(a,x,y,ww,fam,seed)
        nonnat=fit_binary(a,x,why!='NATURAL',ww,fam,seed+1)
        return dict(first=direct,second=nonnat,type='PRODUCT')
    return dict(first=fit_binary(a,x,y,ww,fam,seed),second=None,type='DIRECT')
def pair_pred(obj,X):
    if not len(X):return np.empty(0,np.float32)
    p=obj['first'].predict_proba(X)[:,1]
    if obj['second'] is not None:p*=obj['second'].predict_proba(X)[:,1]
    return p.astype(np.float32)
def train(a,D,X,ix,spec,seed):
    _,rep,_,_,_,route=spec;t=D['t'];c=D['c'];ep=c.ep.to_numpy(int)[ix]
    y=c.good.to_numpy(bool)[ix];kn=t.known.to_numpy(bool)[ep];why=t.unknown_reason.to_numpy()[ep]
    weights=1./np.bincount(ep,minlength=len(t))[ep]
    people=t.truth.iloc[np.unique(ep)].value_counts()
    weights/=t.truth.iloc[ep].map(people).to_numpy(float)
    dim=int(rep[3:]) if rep.startswith('LAT') else 0
    with threadpool_limits(limits=a.ml_threads):
        tr=fit_transform(X[ix],dim) if dim else None;xx=transform(X[ix],tr)
        obj=fit_pair(a,xx,y,kn,why,weights,spec,seed);local={}
        if route!='NONE':
            rr=routing(t,route)[ep]
            for k in sorted(set(rr)-{''}):
                j=np.flatnonzero(rr==k)
                if len(j)<a.local_min or min(int(y[j].sum()),int((~y[j]).sum()))<100:continue
                if min(int((why[j]=='NATURAL').sum()),int((why[j]=='MASKED').sum()))<40:continue
                budget(a);local[k]=fit_pair(a,xx[j],y[j],kn[j],why[j],weights[j],spec,seed+10+len(local))
        return dict(global_model=obj,local=local,transform=tr,route=route)
def predict(a,obj,D,X,ix):
    with threadpool_limits(limits=a.ml_threads):
        xx=transform(X[ix],obj['transform']);p=pair_pred(obj['global_model'],xx)
        if obj['local']:
            rr=routing(D['t'],obj['route'])[D['c'].ep.to_numpy(int)[ix]]
            for k,mdl in obj['local'].items():
                j=np.flatnonzero(rr==k)
                if len(j):p[j]=.5*p[j]+.5*pair_pred(mdl,xx[j])
    return p
def experiment(a,trainD,auditD,spec):
    sid=spec[0];dst=a.p/'models';dst.mkdir(exist_ok=True,mode=0o700)
    final=dst/(sid+'_scores.joblib');old=cache_read(a,final)
    if old is not None:return old
    X,names=feature_matrix(trainD,spec[1]);Y,nn=feature_matrix(auditD,spec[1]);need(names==nn,'train/audit feature order')
    cf=folds(trainD['t'])[trainD['c'].ep.to_numpy(int)];sc=np.full(len(X),np.nan,np.float32);stats=[]
    for k in range(5):
        tr=np.flatnonzero(cf!=k);va=np.flatnonzero(cf==k);fp=dst/(sid+f'_fold{k}.joblib');o=cache_read(a,fp)
        if o is None:
            budget(a);start=time.monotonic();mdl=train(a,trainD,X,tr,spec,64300+k)
            o=dict(va=va,score=predict(a,mdl,trainD,X,va),locals=sorted(mdl['local']),seconds=round(time.monotonic()-start,2))
            cache_save(a,fp,o);del mdl;gc.collect()
        need(np.array_equal(o['va'],va) and np.isfinite(o['score']).all(),'OOF cache');sc[va]=o['score']
        stats.append(dict(fold=k,train_rows=len(tr),valid_rows=len(va),locals=','.join(o['locals']),seconds=o['seconds']))
        log('T_FOLD',a.uf,sid,k,len(tr),len(va),o['seconds'],o['locals'])
    need(np.isfinite(sc).all(),'missing folds')
    mod=dst/(sid+'_model.joblib');obj=cache_read(a,mod)
    if obj is None:
        budget(a);obj=train(a,trainD,X,np.arange(len(X)),spec,64300);cache_save(a,mod,obj)
    au=predict(a,obj,auditD,Y,np.arange(len(Y)));out=dict(train=sc,audit=au,folds=stats,locals=sorted(obj['local']),features=names)
    cache_save(a,final,out);del obj,X,Y;gc.collect();return out
def same_ref(x,y):
    a=pd.notna(x)&pd.notna(y);v=np.zeros(len(a),bool);v[a]=x[a]==y[a];return v
def policy_mask(D,ch,pol):
    bm,br,bc,bv=D['baseline'];eligible=candidate_rule(D,ch,pol['rule'])&(ch['margin']>=pol['margin'])&(ch['score']>=pol['cut'])
    if pol['mode']=='ADD':
        take=eligible&~bm&~bv
        return bm|take,np.where(bm,bc,ch['good'])
    if pol['mode']=='VETO':
        return bm&eligible&same_ref(br,ch['ref']),bc
    return eligible,ch['good']
def thresholds(D,ch):
    t=D['t'];pool=priority(t);kn,na,ma=reasons(t);bm,br,bc,bv=D['baseline']
    # Exact prefix counts at fixed and empirical tail operating points.
    # Pool has one group per person; no independent claim from repeated CV.
    choices={};sc=ch['score'];cat=np.column_stack([kn&ch['good'],kn&~ch['good'],na,ma]).astype(np.int64)
    cat0=np.column_stack([kn&bc,kn&~bc,na,ma]).astype(np.int64)
    nk,nn,nm=(int(x[pool].sum()) for x in (kn,na,ma))
    for mode in ('SOLO','ADD','VETO'):
        for rule in ('ALL','SUP2','SUP3','CLINICAL','UNIQUE','GAP2','POOL4'):
            seed=candidate_rule(D,ch,rule)
            for margin in (0.,.02,.1,.2):
                eligible=seed&(ch['margin']>=margin);offset=np.zeros(4,np.int64);cols=cat
                if mode=='ADD':
                    offset=cat0[pool&bm].sum(axis=0);eligible &= ~bm&~bv
                elif mode=='VETO':
                    eligible &= bm&same_ref(br,ch['ref']);cols=cat0
                ix=np.flatnonzero(pool&eligible);ix=ix[np.argsort(-sc[ix],kind='stable')]
                if not len(ix):continue
                cuts=np.unique(np.r_[np.linspace(.0,1.,101),.995,.999,.9995,.9999,.99999,
                    np.quantile(sc[ix],np.linspace(.5,1.,161)),np.quantile(sc[ix],np.linspace(.95,1.,101))])
                ns=np.searchsorted(-sc[ix],-cuts,side='right')
                cnt=np.vstack([np.zeros((1,4),np.int64),np.cumsum(cols[ix],axis=0)])[ns]+offset
                zz=metrics_counts(*cnt.T,nk,nn,nm)
                scenario_ok=np.ones(len(cuts),bool);screen_ok=np.ones(len(cuts),bool)
                if np.any(zz['strict_math']|zz['dev_screen']):
                    for scenario in t.scenario.unique():
                        block=t.scenario.eq(scenario).to_numpy()
                        idx=np.flatnonzero(block&eligible);idx=idx[np.argsort(-sc[idx],kind='stable')]
                        v=np.searchsorted(-sc[idx],-cuts,side='right')
                        c0=cat0[block&bm].sum(axis=0) if mode=='ADD' else np.zeros(4,np.int64)
                        counts=np.vstack([np.zeros((1,4),np.int64),np.cumsum(cols[idx],axis=0)])[v]+c0
                        total=counts.sum(axis=1)
                        scenario_ok &= (total<50)|(div(counts[:,0],total)>=.995)
                        screen_ok &= (counts[:,2]+counts[:,3])==0
                for tier,ok in [('STRICT',zz['strict_math']&scenario_ok),('SCREEN',zz['dev_screen']&scenario_ok&screen_ok),
                       ('PRATA99',(zz['accepted']>=100)&(zz['precision']>=.99)),
                       ('PRATA98',(zz['accepted']>=100)&(zz['precision']>=.98))]:
                    ii=np.flatnonzero(ok)
                    if not len(ii):continue
                    # For an incremental policy, require improvement over base;
                    # VETO is diagnostic and may sacrifice recall.
                    if mode=='ADD':
                        ii=ii[zz['correct'][ii]>offset[0]]
                        if tier.startswith('PRATA'):
                            inc=cnt-offset;incr=inc.sum(axis=1)
                            cut0=.99 if tier=='PRATA99' else .98
                            ii=ii[(incr[ii]>=100)&(div(inc[:,0],incr)[ii]>=cut0)]
                    if not len(ii):continue
                    j=ii[np.lexsort((zz['projected_ppv_l95_05'][ii],zz['precision'][ii],zz['correct'][ii]))[-1]]
                    key=(int(zz['correct'][j]),float(zz['precision'][j]),float(zz['projected_ppv_l95_05'][j]))
                    p=dict(mode=mode,rule=rule,margin=float(margin),cut=float(cuts[j]),tier=tier)
                    old=choices.get((mode,tier))
                    if old is None or key>old[0]:choices[(mode,tier)]=(key,p)
    return [p for _,p in choices.values()]
def cohort_metrics(D,mask,correct,uf,sid,phase,policy,pc=False):
    t=D['t'];rows=[];pool=priority(t)
    views=[('ALL',pool)]+[(str(z),t.scenario.eq(z).to_numpy()) for z in sorted(t.scenario.unique())]
    if phase=='OOF' and not pc:views += [(f'FOLD_{i}',pool&(folds(t)==i)) for i in range(5)]
    if pc:
        pmap=defaultdict(list)
        for i,pcs in enumerate(t.pcdts):
            for code in pcs:pmap[code].append(i)
        pmap={code:np.asarray(ix,int) for code,ix in pmap.items()}
    for z,ii in views:
        row=dict(uf=uf,experiment=sid,phase=phase,scenario=z,mode=policy['mode'],tier=policy['tier'])
        if not pc:rows.append(dict(**row,**met(t.loc[ii],mask[ii],correct[ii])))
        else:
            for pc0,ix in sorted(pmap.items()):
                sel=ix[ii[ix]]
                if len(sel)<100:continue
                rows.append(dict(**row,pcdt=pc0,**met(t.iloc[sel],mask[sel],correct[sel])))
    return rows
def stability(rows,tier):
    # Predeclared check on supported DEV scenarios; folds are diagnostic.
    rr=[r for r in rows if r['scenario']!='ALL' and not r['scenario'].startswith('FOLD_')]
    return all((x['accepted']<50 or x['precision']>=.995) and (tier!='SCREEN' or x['wrong_natural']+x['wrong_masked']==0) for x in rr)
def fit_ranking(D,ch,uf,sid,phase):
    t=D['t'];p=priority(t);c=D['c'];ep=c.ep.to_numpy(int);eligible=np.zeros(len(t),bool);exists=np.zeros(len(t),bool)
    exists[ep]=True;eligible[ep[c.good.to_numpy(bool)]]=True
    return [dict(uf=uf,experiment=sid,phase=phase,groups=int(p.sum()),known=int((p&t.known.to_numpy(bool)).sum()),
        with_candidate=int((p&exists).sum()),known_with_correct_candidate=int((p&eligible).sum()),
        correct_top=int((p&ch['good']).sum()))]

def legacy():
    global q,r,p,o,n,m,g,b,d,e,f,l,j,k,h
    import suslabx_pid_v4q_consolidacao as q
    import suslabx_pid_v4r_homologacao as r
    p=q.p;o=q.o;n=q.n;m=q.m;g=q.g;b=q.b;d=q.d;e=q.e;f=q.f;l=q.l;j=l.j;k=l.k;h=l.h
    for mod in (q,r,l):
        path=Path(mod.__file__);need(sha(path)==PINS[path.name],'legacy code pin '+path.name)
    f.verify()
    for mod,expected in ((g,h.G_PIN),(f,h.F_PIN),(p,q.P_PIN),(o,p.O_PIN),(n,o.N_PIN),(m,n.M_PIN),
                         (h,j.H_PIN),(j,k.J_PIN),(k,l.K_PIN)):
        need(sha(mod.__file__)==expected,'dependency pin '+str(mod.__file__))
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
def go_blocks(a):
    qm,qs,fr,fsha=r.verify_frozen(a)
    prior=p.blocks(a);extra=[]
    pp=a.v4q/'private'/'train'
    for root in sorted(pp.glob('FIT_C_M*')):
        if not (root/'pcdt'/'done.json').exists():continue
        p.check_block(root/'pcdt',fr['manifest']);vm=p.check_block(root/'v4');p.check_block(root/'v3')
        extra.append(('HIST',root.name,root/'pcdt/pairs.parquet',root/'pcdt/targets.parquet',root/'v4/features.parquet',root/'v3/pairs.parquet',vm['features']))
    need(len(extra)>0,'missing Q expansion cache')
    return prior+extra,qs,fr,fsha
def go_top_data(a,pa,ta,models,rich,base):
    ta=ta.reset_index(drop=True);n=len(ta);pa=pa.reset_index(drop=True)
    for _,mdl in models.values():
        if hasattr(mdl,'n_jobs'):mdl.n_jobs=a.ml_threads
    sc=p.rank_predict(a,pa,models);views=list(p.RANKS)+['ENSEMBLE'];nv=len(views)
    tops=np.full((n,nv),-1,int);scores=np.zeros((n,nv),np.float32);marg=np.zeros_like(scores);hard=np.zeros((n,nv),bool)
    gid=pd.Index(ta.gid)
    for v,name in enumerate(views):
        z=p.best_rows(pa,sc[name]);first=z.drop_duplicates('gid');runner=z[z.duplicated('gid')].set_index('gid')
        ix=gid.get_indexer(first.gid);need((ix>=0).all(),'target alignment')
        rid=first._row.to_numpy(int);tops[ix,v]=rid;scores[ix,v]=first._score.to_numpy()
        marg[ix,v]=first._score.to_numpy()-first.gid.map(runner._score).fillna(0.).to_numpy()
        u=pa.iloc[rid];t=ta.iloc[ix]
        hard[ix,v]=(u.bg.le(2).to_numpy()&u.lag.between(0,6).to_numpy()&u.pool.le(64).to_numpy()&
            t.old_pool.le(64).to_numpy()&t.old_base_pool.le(64).to_numpy()&t.old_cep_pool.le(64).to_numpy()&(marg[ix,v]>1e-9))
    cols=list(dict.fromkeys(o.BASE_FEATS+list(p.PROXY)+rich));names=cols+[f'RANK::{v}' for v in views]+[
        f'TOP::{v}' for v in views]+[f'MARGIN::{v}' for v in views]+[f'AGREE::{v}' for v in views]+['SUPPORT','VOTES']
    frames=[];xx=[]
    for v,name in enumerate(views):
        sel=hard[:,v].copy()
        for z in range(v):sel &= ~(hard[:,z]&(tops[:,v]==tops[:,z]))
        ep=np.flatnonzero(sel);rid=tops[ep,v];u=pa.iloc[rid];eq=tops[ep]==rid[:,None];supp=(eq&hard[ep]).sum(axis=1);votes=eq.sum(axis=1)
        X=np.column_stack([u[cols].to_numpy(np.float32),np.column_stack([sc[z][rid] for z in views]),scores[ep],marg[ep],eq,supp,votes]).astype(np.float32)
        c=pd.DataFrame(dict(ep=ep,ref=u.ref.to_numpy(),good=u.y.to_numpy(bool),support=supp,
            clinical=(u.same_reg.eq(1)&u.same_med.eq(1)&u.same_cnes.eq(1)).to_numpy(),
            unique=u.pool.le(1).to_numpy(),gap=u.lag.to_numpy(float),pool=u.pool.to_numpy(float)))
        xx.append(X);frames.append(c)
    c=pd.concat(frames,ignore_index=True);X=np.concatenate(xx)
    bt=base.set_index('gid').reindex(ta.gid);need(bt.truth.notna().all() and bt.truth.to_numpy().tolist()==ta.truth.to_numpy().tolist(),'Q baseline alignment')
    with patch.object(p,'rule',side_effect=q.qrule):bm=p.accept(bt,a.gold)
    br=bt.top_ref.to_numpy(object);bc=bt.correct.to_numpy(bool);bv=np.zeros(len(bt),bool)
    return make_data(ta,c,X,names,(bm,br,bc,bv))
def prepare_go(a,bs,qs,fr):
    paths=[a.p/(name+'.joblib') for name in ('train_full','audit_full')]
    old=[cache_read(a,x) for x in paths]
    if all(x is not None for x in old):return tuple(old)
    del old;gc.collect()
    a.gold=fr['winner']['policy'];ctx=SimpleNamespace(msha=fr['manifest'])
    # p.load does cached Parquet joins only. No new candidate dictionary.
    budget(a);data,rich=p.load(a,bs);trainD=[];auditD=[]
    need(len(data['HIST'][1])==qs['train_groups'] and len(data['AUDIT'][1])==qs['audit_groups'],'Q DEV counts')
    for z in range(5):
        fp=a.p/f'go_candidates_fold{z}.joblib';old=cache_read(a,fp)
        if old is None:
            budget(a);pr=a.v4q/'private'/f'models_fold_{z}.joblib';models=g.cached(ctx,pr)
            ref=g.cached(ctx,a.v4q/'private'/f'fold_{z}.joblib')
            need(models is not None and ref is not None and tuple(models)==p.RANKS,'Q fold cache')
            old=[]
            for split,tag in (('HIST','CAL'),('AUDIT','AUDIT')):
                pa,ta=data[split];old.append(go_top_data(a,pa[pa.fold.eq(z)],ta[ta.fold.eq(z)],models,rich,ref['FULL5_'+tag]))
            cache_save(a,fp,old);del models,ref;gc.collect()
        trainD.append(old[0]);auditD.append(old[1]);log('T_GO_CACHE_FOLD',z,len(old[0]['t']),len(old[1]['t']))
    del data;gc.collect()
    train=combine_data(trainD);audit=combine_data(auditD)
    del trainD,auditD;gc.collect()
    need(not set(train['t'].truth)&set(audit['t'].truth),'GO audit overlap')
    need(met(train['t'],train['baseline'][0],train['baseline'][2])['correct']==7257,'Q training baseline replay')
    need(met(audit['t'],audit['baseline'][0],audit['baseline'][2])['correct']==1008,'Q audit baseline replay')
    for x,z in zip(paths,(train,audit)):cache_save(a,x,z)
    return train,audit
def sp_raw(a,can,base,z):
    # Standalone RAW route: candidates/attributes from the two raw rankers
    # only. FULL/LAT use the original SVD+raw candidate union.
    views=('RAW_ALL_ET','RAW_ALL_RF');frames=[];metas=[];ctx=SimpleNamespace(msha=a.gsha)
    for v in views:
        obj=g.cached(ctx,a.v4g/'private'/f'score_{v}_{z}.joblib')
        need(obj is not None,'missing SP raw rank')
        t,meta=obj;t=t.iloc[j.align(t,can)].reset_index(drop=True)
        cols=[x for x in meta if 'svd' not in x.lower()]
        safe_features(cols);frames.append(t);metas.append(cols)
    union=list(dict.fromkeys(metas[0]+metas[1]));refs=[x.best_ref.to_numpy() for x in frames]
    hard=[f.mask_rule(t,h.policy(v,'NEW','ALL',0,0,0,0))&t.best_ref.notna().to_numpy() for t,v in zip(frames,views)]
    cc=[];xx=[]
    for i,t in enumerate(frames):
        sel=hard[i].copy()
        for y in range(i):sel &= ~(hard[y]&j.same_ref(refs[i],refs[y]))
        ix=np.flatnonzero(sel);eq=np.column_stack([j.same_ref(refs[i][ix],v[ix]) for v in refs])
        sup=(eq&np.column_stack([hh[ix] for hh in hard])).sum(axis=1)
        mat=np.full((len(ix),len(union)),np.nan,np.float32);mat[:,[union.index(x) for x in metas[i]]]=t[metas[i]].to_numpy(np.float32)[ix]
        x=np.column_stack([mat,*[v[['score','margin']].to_numpy(np.float32)[ix] for v in frames],eq,sup]).astype(np.float32)
        xx.append(x)
        cc.append(pd.DataFrame(dict(ep=ix,ref=refs[i][ix],good=t.top_correct.to_numpy(bool)[ix],support=sup,
            clinical=f.mask_rule(t,h.policy(views[i],'NEW','CLINICAL',0,0,0,0))[ix],
            unique=f.mask_rule(t,h.policy(views[i],'NEW','UNIQUE',0,0,0,0))[ix],
            gap=t.top_gap_months.to_numpy(float)[ix],pool=t.union_n.to_numpy(float)[ix])))
    names=union+['RAW_ET_SCORE','RAW_ET_MARGIN','RAW_RF_SCORE','RAW_RF_MARGIN','MATCH_RAW_ET','MATCH_RAW_RF','RAW_SUPPORT']
    return make_data(can,pd.concat(cc,ignore_index=True),np.concatenate(xx),names,base)
def sp_pcdt(a,z,can,inv):
    paths=[]
    for i,_ in enumerate(inv['samples'][z]):
        pp=a.v4g/'private'/'pairs'/f'{z}_{i:02d}'/'v4'
        marker=p.check_block(pp);need(marker['fingerprint']['dev'],'SP non-DEV block')
        paths.append(pp/'targets.parquet')
    db=g.connect(a,a.output/'spill')
    try:t=db.execute('SELECT eid,truth,cids FROM '+b.pq(paths)).fetchdf()
    finally:db.close()
    need(t.eid.is_unique and len(t)==len(can),'SP PCDT grain')
    t=t.set_index('eid').reindex(can.eid)
    need(np.array_equal(t.truth.to_numpy(),can.truth.to_numpy()),'SP PCDT alignment')
    return t.cids.map(lambda x:tuple(sorted({o.CID_MAP[v] for v in ([] if x is None or isinstance(x,float) else x) if v in o.CID_MAP}))).to_numpy()
def sp_parents(a):
    js,ks,pins=l.establish(a)
    lm=readj(a.v4l/'manifest.json');ls=readj(a.v4l/'status.json')
    need(lm['code']==m.L_PIN and lm['parents']==pins and ls['status']=='V4L_COMPLETE' and not ls['test_consumed'] and ls['production_assignments']==0,'SP L provenance')
    inv=readj(a.v4g/'private'/'inventory.json');need(inv['manifest']==a.gsha,'G inventory')
    # Verify only named DEV target samples, not any reserved groups.
    artifacts={x[0]:x for x in inv['artifacts']}
    for z in l.ZS:
        for pp in inv['samples'][z]:b.verify([artifacts[pp]])
    return js,ks,ls,lm,inv
def prepare_sp(a,parents):
    js,ks,ls,lm,inv=parents;ctx=SimpleNamespace(msha=sha(a.v4l/'manifest.json'))
    allpaths=[a.p/(x+'.joblib') for x in ('train_full','audit_full','train_raw','audit_raw')]
    old=[cache_read(a,x) for x in allpaths]
    if all(x is not None for x in old):return tuple(old)
    del old;gc.collect()
    budget(a);rr0={v:j.get_compact(a,v) for v in l.VIEWS}
    can={z:rr0['SVD_ALL_RF'][z][['eid','truth','known','unknown_reason']].copy().reset_index(drop=True) for z in l.ZS}
    rr={v:k.aligned(rr0[v],can) for v in l.VIEWS};del rr0;gc.collect()
    base={}
    for z in l.ZS:
        parts=[]
        for pol in a.base['policy']:
            t=rr[pol['config']][z]
            parts.append((h.mask(t,pol),t.best_ref.to_numpy(),t.top_correct.to_numpy(bool)))
        base[z]=j.combine(parts)
    need(k.metrics(can,base)==a.base['metrics'],'H replay mismatch')
    base,_=l.replay(a,can,base,js,ks,rr)
    D={}
    for z in l.ZS:
        x=g.cached(ctx,a.v4l/'private'/f'candidates_{z}.joblib');need(x is not None,'missing L candidate cache')
        c=x['c'];ep=c.ep.to_numpy(int)
        for i,v in enumerate(l.VIEWS):
            ii=c.view.eq(i).to_numpy();need(np.array_equal(c.ref.to_numpy()[ii],rr[v][z].best_ref.to_numpy()[ep[ii]]),'L cache row alignment')
        D[z]=x
    del rr;gc.collect()
    jobs={sid:(kind,arg) for sid,kind,arg in lm['jobs']}
    def score(sid):
        kind,arg=jobs[sid]
        if kind=='HEUR':return {z:D[z]['H'][:,l.HEURS.index(arg)] for z in l.ZS}
        if kind=='FIT':
            obj=g.cached(ctx,a.v4l/'private'/(sid+'_scores.joblib'));need(obj is not None,'L score cache');return obj['scores']
        if kind=='REUSE':return score(arg)
        if kind=='ENS':
            ids,how=arg;return l.ensemble({x:score(x) for x in ids},ids,how)
        raise ValueError(kind)
    for pol in ls['winner']['policy_chain']:
        base=l.apply(base,l.select(can,D,score(pol['experiment'])),pol)
    need(k.metrics(can,base)==ls['winner']['metrics'],'L replay mismatch');log('T_REPLAY_SP_L_OK')
    names=pd.read_csv(a.v4l/'atributos.tsv',sep='\t').name.tolist()
    parts={};raw={}
    for z in l.ZS:
        q0=a.p/f'sp_data_{z}.joblib';prev=cache_read(a,q0)
        if prev is None:
            budget(a);tt=can[z].assign(scenario=z,pcdts=sp_pcdt(a,z,can[z],inv))
            c=D[z]['c'].rename(columns={'CLINICAL':'clinical','UNIQUE':'unique'})
            prev=(make_data(tt,c,D[z]['X'],names,base[z]),sp_raw(a,tt,base[z],z));cache_save(a,q0,prev)
        parts[z]=prev[0];raw[z]=prev[1];log('T_SP_CACHE',z,len(prev[0]['t']),len(prev[0]['c']),len(prev[1]['c']))
    del D,can,base;gc.collect()
    train=combine_data([parts[z] for z in l.GATE]);audit=combine_data([parts[z] for z in l.CAL])
    trainraw=combine_data([raw[z] for z in l.GATE]);auditraw=combine_data([raw[z] for z in l.CAL])
    need(not set(train['t'].truth)&set(audit['t'].truth),'SP audit overlap')
    del parts,raw;gc.collect()
    for x,y in zip(allpaths,(train,audit,trainraw,auditraw)):cache_save(a,x,y)
    return train,audit,trainraw,auditraw

# F: independent provisional clustering experiment. The extraction targets
# only groups already in the DEV data, never a new labelled/reserved group.
def singleton(x):
    if x is None:return None
    v=set(x);return next(iter(v)) if len(v)==1 else None
def cluster_diagnostic(rows,strict):
    # row is a reference-free clinical profile; truth is evaluated only outside.
    start=defaultdict(list);keys=[];med=[];cid=[];reg=[]
    for i,x in enumerate(rows):
        key=(x['sx'],singleton(x['muns']),singleton(x['cneses']))
        keys.append(key);med.append(set(x['meds'] or []));cid.append(set(x['cids'] or []));reg.append(set(x['regimens'] or []))
        if key[0] in (1,2) and all(k is not None for k in key):start[(key,x['m0'])].append(i)
    def compatible(i,j):
        x,y=rows[i],rows[j]
        return keys[i]==keys[j] and keys[i][0] in (1,2) and all(k is not None for k in keys[i]) and max(x['blo'],y['blo'])<=min(x['bhi'],y['bhi']) and bool(med[i]&med[j]) and bool(cid[i]&cid[j]) and (not strict or bool(reg[i]&reg[j])) and (x['m1']<y['m0'] or y['m1']<x['m0'])
    nxt=defaultdict(list);prev=defaultdict(list);blocked=set()
    for i,x in enumerate(rows):
        for delta in (1,) if strict else (1,2):
            js=start.get((keys[i],x['m1']+delta),[])
            # A dense block is ambiguous, not a sample of 128 candidates.
            if len(js)>128:blocked.add(i);blocked.update(js);continue
            for j0 in js:
                if compatible(i,j0):nxt[i].append(j0);prev[j0].append(i)
    root=list(range(len(rows)));mem={i:[i] for i in range(len(rows))}
    def find(i):
        while root[i]!=i:i=root[i]
        return i
    for i in sorted(nxt,key=lambda j:(rows[j]['m1'],j)):
        if i in blocked or len(nxt[i])!=1:continue
        j0=nxt[i][0]
        if j0 in blocked or len(prev[j0])!=1:continue
        a,b=find(i),find(j0)
        if a==b:continue
        union=mem[a]+mem[b]
        if len(union)>4 or max(rows[k]['m1'] for k in union)-min(rows[k]['m0'] for k in union)>18:continue
        if not all(compatible(x,y) for x in mem[a] for y in mem[b]):continue
        if max(rows[k]['blo'] for k in union)>min(rows[k]['bhi'] for k in union):continue
        if not set.intersection(*(med[k] for k in union)) or not set.intersection(*(cid[k] for k in union)):continue
        if strict and not set.intersection(*(reg[k] for k in union)):continue
        root[b]=a;mem[a]=union;del mem[b]
    return list(mem.values())
def cluster_metrics(clusters,truth):
    ncorrect=npairs=nmulti=npure=ne=0
    for cl in clusters:
        if len(cl)<2:continue
        nmulti+=1;ne+=len(cl);v=[truth[i] for i in cl];nm=len(v);npairs+=nm*(nm-1)//2
        ncorrect+=sum(n*(n-1)//2 for n in Counter(v).values());npure+=int(len(set(v))==1)
    truepairs=sum(n*(n-1)//2 for n in Counter(truth).values())
    return dict(episodes=len(truth),truth_groups=len(set(truth)),multi_clusters=nmulti,pure_clusters=npure,
        clustered_episodes=ne,accepted_pairs=npairs,correct_pairs=ncorrect,true_pairs=truepairs,
        precision=ncorrect/max(1,npairs),ci95_lower=float(wilson(ncorrect,npairs)),recall_pairs=ncorrect/max(1,truepairs))
def trajectories(a,train,audit):
    fp=a.output/'trajetorias.tsv'
    if fp.exists():return
    cfg=readj(a.v3/'manifest.json')['config']
    scopes=[]
    if a.uf=='GO':
        for D,z,key in ((train,'FIT_C','FIT_C_GO'),(audit,'BRIDGE','TEST_GO'),(audit,'CAL','CAL_GO')):
            if D['t'].scenario.eq(z).any():scopes.append((D,z,dict(cfg['plans'][key])))
    else:
        # Exact G plan reconstruction: the late scenarios share V3 LATE
        # recent target; use the same parent helper, never build new pairs.
        a.oldfreeze=readj(a.v4d/'freeze.json')
        plans=g.setup(a)
        for D,z in ((train,'LATE_TRAIN'),(audit,'LATE_CAL'),(train,'BRIDGE')):
            scopes.append((D,z,plans[z]))
    rows=[]
    for D,z,pl in scopes:
        budget(a);refs=D['t'].loc[D['t'].scenario.eq(z),['eid','truth']].copy()
        refs=refs.assign(_order=refs.truth.map(lambda x:hashlib.sha256(('v4t_cluster:'+str(x)).encode()).hexdigest())).sort_values('_order').head(a.cluster_groups).drop(columns='_order')
        # All episodes of each already exposed sampled group in this period.
        # A thinned population is not representative for cluster precision.
        aps,acc,_,aud=d.paths(a,pl)
        for file in acc:b.checked(a.v2,file)
        db=g.connect(a,a.output/'spill')
        try:
            db.register('_dev_refs',refs)
            db.execute('CREATE TEMP TABLE _selected AS SELECT DISTINCT truth FROM _dev_refs').fetchall();db.unregister('_dev_refs')
            df=db.execute(f"""SELECT e.eid,e.ref AS truth,e.sx,e.blo,e.bhi,e.m0,e.m1,e.muns,e.cneses,e.meds,e.cids,e.regimens
              FROM {b.pq(acc)} e JOIN _selected s ON e.ref=s.truth
              WHERE e.sx IN (1,2) AND e.blo IS NOT NULL AND e.bhi IS NOT NULL AND e.blo<=e.bhi
              ORDER BY e.eid""").fetchdf()
        finally:db.close()
        need(df.eid.is_unique and set(df.truth)<=set(refs.truth),'cluster DEV scope')
        truth=df.pop('truth').tolist();ds=df.to_dict('records')
        for x in ds:
            for v in ('muns','cneses','meds','cids','regimens'):x[v]=list(x[v]) if x[v] is not None else []
        for strict in (False,True):
            row=dict(uf=a.uf,scenario=z,strategy='EXACT_REGIMEN_1M' if strict else 'MED_CID_2M',sampled_groups=len(refs),
                warning='THINNED_DEV_COHORT_NOT_PRODUCTION',**cluster_metrics(cluster_diagnostic(ds,strict),truth))
            rows.append(row);log('T_CLUSTER',a.uf,z,row['strategy'],row['accepted_pairs'],row['correct_pairs'])
    save_tsv(fp,rows)

def base_report(a,ds):
    rows=[]
    for D,phase in zip(ds[:2],('OOF','AUDIT_DEV')):
        bm,br,bc,bv=D['baseline']
        rows+=cohort_metrics(D,bm,bc,a.uf,'BASELINE',phase,dict(mode='FROZEN',tier='BASELINE'))
    return rows
def eval_experiment(a,sid,ds,score,seconds):
    train,audit=ds;tr=choose_episode(train['t'],score['train'],train['c']);au=choose_episode(audit['t'],score['audit'],audit['c'])
    metrics=[];results=[]
    for pol in thresholds(train,tr):
        rr=[];incremental={}
        for D,ch,phase in ((train,tr,'OOF'),(audit,au,'AUDIT_DEV')):
            mask,cor=policy_mask(D,ch,pol)
            rr+=cohort_metrics(D,mask,cor,a.uf,sid,phase,pol)
            if pol['mode']=='ADD':
                pool=priority(D['t']);inc=mask&~D['baseline'][0];v=met(D['t'].loc[pool],inc[pool],cor[pool])
                prefix='oof' if phase=='OOF' else 'audit'
                incremental.update({prefix+'_increment_'+k:v[k] for k in ('accepted','correct','precision','wrong_unknown')})
        oof=[r for r in rr if r['phase']=='OOF'];audit_rows=[r for r in rr if r['phase']=='AUDIT_DEV']
        trm=next(x for x in oof if x['scenario']=='ALL');aum=next(x for x in audit_rows if x['scenario']=='ALL')
        good=stability(oof,pol['tier']) if pol['tier'] in ('STRICT','SCREEN') else False
        results.append(dict(uf=a.uf,experiment=sid,dataset='RAW_ROUTE' if sid.startswith('RAWROUTE_') else 'FULL_UNION',
            mode=pol['mode'],tier=pol['tier'],policy=json.dumps(pol,sort_keys=True),oof_stable=good,
            oof_accepted=trm['accepted'],oof_correct=trm['correct'],oof_precision=trm['precision'],oof_recall=trm['recall'],
            oof_bound05=trm['projected_ppv_l95_05'],oof_wrong_unknown=trm['wrong_natural']+trm['wrong_masked'],
            audit_accepted=aum['accepted'],audit_correct=aum['correct'],audit_precision=aum['precision'],audit_recall=aum['recall'],
            audit_bound05=aum['projected_ppv_l95_05'],audit_wrong_unknown=aum['wrong_natural']+aum['wrong_masked'],
            audit_math_pass=aum['strict_math'],audit_screen=aum['dev_screen'],
            local_models=','.join(score.get('locals',[])),features=len(score.get('features',[])),seconds=round(seconds,2),**incremental))
        metrics+=rr
    ranking=fit_ranking(train,tr,a.uf,sid,'OOF')+fit_ranking(audit,au,a.uf,sid,'AUDIT_DEV')
    folds0=[dict(uf=a.uf,experiment=sid,**z) for z in score.get('folds',[])]
    return dict(results=results,metrics=metrics,ranking=ranking,folds=folds0,experiment=sid,seconds=seconds)
def score_ensemble(scores,members,how):
    need(all(x in scores for x in members),'ensemble missing member')
    fn=np.mean if how=='MEAN' else np.min
    return {phase:fn(np.stack([scores[n][phase] for n in members]),axis=0).astype(np.float32) for phase in ('train','audit')}
def select_winners(rows):
    # Only OOF, never AUDIT; independent validation will be separate.
    best={}
    for row in rows:
        tier=row['tier']
        if tier in ('STRICT','SCREEN') and not row['oof_stable']:continue
        key=(row['mode'],tier)
        rank=(row['oof_correct'],row['oof_precision'],row['oof_bound05'])
        if key not in best or rank>best[key][0]:best[key]=(rank,row)
    return [x[1] for x in best.values()]
def update_reports(a,base,done,planned,state,reason=None):
    rows=[r for x in done for r in x['results']]
    save_tsv(a.output/'experimentos.tsv',rows)
    save_tsv(a.output/'metricas.tsv',base+[r for x in done for r in x['metrics']])
    save_tsv(a.output/'ranking.tsv',[r for x in done for r in x['ranking']])
    save_tsv(a.output/'folds.tsv',[r for x in done for r in x['folds']])
    save_tsv(a.output/'execucoes.tsv',[dict(experiment=x['experiment'],seconds=round(x['seconds'],2),policies=len(x['results'])) for x in done])
    winners=select_winners(rows);save_tsv(a.output/'seletores.tsv',winners)
    summary=[dict(experiment=x['experiment'],mode=x['mode'],tier=x['tier'],oof_recall=x['oof_recall'],oof_precision=x['oof_precision'],
        audit_recall=x['audit_recall'],audit_precision=x['audit_precision'],audit_bound05=x['audit_bound05'],
        audit_wrong_unknown=x['audit_wrong_unknown']) for x in winners]
    status(a,state,completed_experiments=len(done),planned_experiments=planned,reason=reason,winners=summary,
           warning='Existing DEV only; GO meta OOF conditional on earlier cross-fitted rankers, not nested. OOF selection; previously exposed AUDIT is diagnostic. PCDT CID proxies and thinned clusters. No production.')
    log('T_STATUS',a.uf,state,len(done),'/',planned,'minutes',round((time.monotonic()-a.start)/60,1))
    return winners
def final_cohorts(a,ds,raw,scores,winners):
    rows=[]
    for D,phase in zip(ds,('OOF','AUDIT_DEV')):
        bm,br,bc,bv=D['baseline'];rows+=cohort_metrics(D,bm,bc,a.uf,'BASELINE',phase,dict(mode='FROZEN',tier='BASELINE'),pc=True)
    for x in winners:
        sid=x['experiment'];pol=json.loads(x['policy']);dd=raw if sid.startswith('RAWROUTE_') else ds
        for D,phase,tag in zip(dd,('OOF','AUDIT_DEV'),('train','audit')):
            ch=choose_episode(D['t'],scores[sid][tag],D['c']);mask,cor=policy_mask(D,ch,pol)
            rows+=cohort_metrics(D,mask,cor,a.uf,sid,phase,pol,pc=True)
    save_tsv(a.output/'pcdt.tsv',rows)
def file_markers(a):
    # No directory traversal of hold/test reserves. Only the explicit DEV
    # inputs below and immutable model artifacts needed for exact replay.
    roots=[a.v4n,a.v4o,a.v4p,a.v4q] if a.uf=='GO' else [a.v4g,a.v4h,a.v4j,a.v4k,a.v4l]
    paths=[]
    for v in roots:
        paths.extend([v/'manifest.json',v/'status.json'])
    if a.uf=='GO':
        paths += [a.v4q/'private'/'frozen_policy.json']
        paths += [a.v4q/'private'/f'{prefix}{i}.json' for i in range(5) for prefix in ('models_fold_','fold_')]
    else:
        paths += [a.v4l/'atributos.tsv',a.v4g/'private'/'inventory.json']
        for z in l.ZS:
            paths += [a.v4l/'private'/f'candidates_{z}.json']
            paths += [a.v4g/'private'/f'score_{v}_{z}.json' for v in ('RAW_ALL_ET','RAW_ALL_RF')]
        paths += [a.v4h/'private'/f'compact_{v}.json' for v in l.VIEWS]+[a.v4h/'private'/'votes.json']
        # Scores required to replay frozen V4J/K/L policy (not private test).
        for src in (a.v4j,a.v4k,a.v4l):
            paths += sorted((src/'private').glob('*_scores.json'))
        jp=readj(a.v4j/'status.json')['winner'];kp=readj(a.v4k/'status.json')['winner']['policy_chain']
        for pol in ([jp['policy']] if jp['type']!='V4H_FROZEN' else [])+kp:
            if pol['gate']=='NEW':
                sid=pol['experiment'];src=a.v4k if '__K_' in sid else a.v4j
                paths.append(src/'private'/(sid+'.json'))
    need(all(x.is_file() for x in paths),'missing parent marker')
    return {str(x):sha(x) for x in paths}
def run(a):
    legacy()
    a.sp_pilot=ROOT/'pid_v4m_piloto_20261224';a.v4q=ROOT/'pid_v4q_go_20261224'
    q.init(a)
    a.uf=a.mode # q.init does not alter either; mode used only in q helpers.
    roots=[a.v4n,a.v4o,a.v4p,a.v4q] if a.uf=='GO' else [a.v4g,a.v4h,a.v4j,a.v4k,a.v4l]
    with contextlib.ExitStack() as locks:
        for v in roots:q.lock(locks,v)
        q.lock(locks,a.output,True)
        markers=file_markers(a);sp=None;bs=None
        if a.uf=='GO':
            bs,qs,fr,fsha=go_blocks(a)
            sources=[b.stat(x) for _,_,x,y,v0,v3,_ in bs for x in (x,y,v0,v3)]
        else:
            sp=sp_parents(a);sources=[]
            for z in l.ZS:
                for i,_ in enumerate(sp[-1]['samples'][z]):
                    pp=a.v4g/'private'/'pairs'/f'{z}_{i:02d}'/'v4'
                    sources += [b.stat(pp/x) for x in ('done.json','targets.parquet')]
        fp=dict(code=sha(__file__),uf=a.uf,markers=markers,sources=sources,specs=SPECS,raw_specs=RAW_SP if a.uf=='SP' else [],
                ensembles=ENSEMBLES,pcdt=PC,families=FAM,mapping=o.MAPPING_SOURCE_SHA256,
                threads=a.ml_threads,trees=a.trees,local_min=a.local_min,cluster_groups=a.cluster_groups,
                sklearn=__import__('sklearn').__version__,numpy=np.__version__,pandas=pd.__version__)
        q.set_manifest(a,fp);status(a,'V4T_PREPARE')
        try:
            if a.uf=='GO':ds=prepare_go(a,bs,qs,fr);raw=None
            else:
                x=prepare_sp(a,sp);ds=x[:2];raw=x[2:]
        except BudgetStop as ex:
            status(a,'V4T_BUDGET_STOP',stage='PREPARE',reason=str(ex));return
        for D in (ds[0],) + ((raw[0],) if raw else ()):
            D['t']['fold']=folds(D['t'])
        b.verify(sources)
        base=base_report(a,ds);done=[];scores={};stopped=None
        save_tsv(a.output/'amostragem.tsv',[dict(uf=a.uf,phase=phase,scenario=z,groups=len(v),known=int(v.known.sum()),
            natural_unknown=int(v.unknown_reason.eq('NATURAL').sum()),masked_unknown=int(v.unknown_reason.eq('MASKED').sum()))
            for D,phase in zip(ds,('OOF','AUDIT_DEV')) for z,v in D['t'].groupby('scenario')])
        jobs=[(x[0],'FIT',x) for x in SPECS]
        if raw:
            for i,x in enumerate(RAW_SP):jobs.insert(5+3*i,(x[0],'FIT_RAW',x))
        # Breadth-first queue: schedule ensembles as soon as their members exist.
        queue=[];ready=set();pending=list(ENSEMBLES)
        for job in jobs:
            queue.append(job);ready.add(job[0])
            for z in pending[:]:
                if set(z[1])<=ready:queue.append((z[0],'ENS',z));pending.remove(z)
        need(not pending,'ensemble roster')
        planned=len(queue)
        try:
            # Distinct diagnostic, not used by any selector or threshold.
            trajectories(a,*ds)
        except BudgetStop as ex:stopped=str(ex)
        except Exception as ex:
            # Isolated optional profile check; continue the principal models.
            # Avoid printing individual labels/data in public logs.
            log('T_CLUSTER_FAILED',type(ex).__name__)
            atomic(a.output/'trajetorias_status.json',dict(status='FAILED',error_type=type(ex).__name__))
        update_reports(a,base,done,planned,'V4T_RUNNING')
        for sid,kind,arg in queue:
            try:
                rpt=a.p/(sid+'_result.json');start=time.monotonic()
                dd=raw if kind=='FIT_RAW' else ds
                if kind=='ENS':s0=score_ensemble(scores,arg[1],arg[2])
                else:s0=experiment(a,*dd,arg)
                scores[sid]=s0
                if rpt.exists():
                    z=readj(rpt);need(z['manifest']==a.msha,'report checkpoint');result=z['result']
                else:
                    budget(a);result=eval_experiment(a,sid,dd,s0,time.monotonic()-start)
                    result['seconds']=round(time.monotonic()-start,2)
                    for row in result['results']:row['seconds']=result['seconds']
                    atomic(rpt,dict(manifest=a.msha,result=result))
                done.append(result);update_reports(a,base,done,planned,'V4T_RUNNING')
            except BudgetStop as ex:
                stopped=str(ex);break
        winners=update_reports(a,base,done,planned,'V4T_BUDGET_STOP' if stopped else 'V4T_COMPLETE',stopped)
        final_cohorts(a,ds,raw,scores,winners);b.verify(sources)
        # Verify exact source manifests/markers after reporting too.
        need(file_markers(a)==markers,'parent marker changed')
        log('T_FINAL',a.uf,a.output/'status.json')
def selftest():
    rng=np.random.default_rng(64251);a=SimpleNamespace(ml_threads=2,trees=12,local_min=300)
    # Unit-level training and SVD; no legacy imports or DuckDB needed.
    n=2400;kn=np.arange(n)%3==0
    why=np.where(kn,'KNOWN',np.where(np.arange(n)%3==1,'NATURAL','MASKED'))
    t=pd.DataFrame(dict(eid=['e'+str(i) for i in range(n)],truth=['t'+str(i) for i in range(n)],
        known=kn,unknown_reason=why,scenario='GATE',pcdts=[('030_DM2',) if i%2 else ('032_DIS',) for i in range(n)]))
    good=kn.copy();x=rng.normal(size=(n,12)).astype(np.float32);x[:,0]+=good*7
    c=pd.DataFrame(dict(ep=np.arange(n),ref=np.where(good,t.truth,'candidate_'+t.truth),
        good=good,support=3,clinical=True,unique=True,gap=1.,pool=1.))
    D=make_data(t,c,x,[f'feat_{k}' for k in range(x.shape[1])])
    a.start=time.monotonic();a.budget_min=20;a.min_free_gib=0;a.max_rss_gib=100
    X,_=feature_matrix(D,'PC')
    for spec in (SPECS[0],SPECS[2],SPECS[3],SPECS[4],SPECS[6],SPECS[7],SPECS[8]):
        tr=np.arange(1800);ob=train(a,D,X,tr,spec,42)
        y=predict(a,ob,D,X,np.arange(1800,n));need(len(y)==600 and np.isfinite(y).all(),'model predictions')
    ff=folds(D['t']);need(len(set(ff))==5,'fold')
    ch=choose_episode(D['t'],np.where(kn,.999,.01),D['c'])
    m0=candidate_rule(D,ch,'ALL')&(ch['score']>.99)
    mm=met(D['t'],m0,ch['good'])
    need(mm['correct']==800 and mm['precision']==1 and mm['dev_screen'] and not mm['strict_math'],'confidence vs zero errors')
    policies=thresholds(D,ch)
    need(any(x['tier']=='SCREEN' and x['mode']=='SOLO' for x in policies),'threshold search')
    # Distinct candidate runner-up and frozen complement preserve old ref.
    dup=c.iloc[:1].assign(ref='not_truth',good=False);D2=make_data(t,pd.concat([c,dup]),np.concatenate([x,x[:1]]),D['names'])
    ch2=choose_episode(t,np.r_[np.where(kn,.999,.01),.999],D2['c'])
    need(ch2['margin'][0]==0 and not candidate_rule(D2,ch2,'ALL')[0],'tie veto')
    old=np.zeros(n,bool);old[0]=True;refs=np.full(n,None,object);refs[0]=t.truth.iloc[0]
    D2['baseline']=(old,refs,old.copy(),np.zeros(n,bool))
    mask,ok=policy_mask(D2,ch2,dict(mode='ADD',rule='ALL',margin=0,cut=.99))
    need(mask[0] and ok[0] and mask.sum()==800,'baseline monotonic')
    rr=[dict(sx=1,muns=['m'],cneses=['c'],meds=['a'],cids=['d'],regimens=['r'],blo=12,bhi=20,m0=i,m1=i) for i in (1,2,3)]
    cl=cluster_diagnostic(rr,True);need(cluster_metrics(cl,['u']*3)['correct_pairs']==3,'complete-link cluster')
    rr[2]['blo']=21;rr[2]['bhi']=30
    cl=cluster_diagnostic(rr,True);need(cluster_metrics(cl,['u','u','v'])['accepted_pairs']==1,'cannot-link')
    # Cohort routing never picks one of overlapping distinct protocols.
    tt=t.iloc[:2].copy();tt['pcdts']=[('030_DM2','032_DIS'),('030_DM2','038_DRC')]
    need(routing(tt,'PC').tolist()==['',''] and routing(tt,'FAM').tolist()==['METABOLIC',''],'multi membership')
    # Full five-fold scoring, checkpoint replay and held DEV evaluation.
    import tempfile
    with tempfile.TemporaryDirectory() as dd:
        a.p=Path(dd);a.msha='synthetic';a.uf='SP'
        au=t.copy();au['truth']='audit_'+au.truth;au['eid']='audit_'+au.eid;au['scenario']='CAL'
        cc=c.copy();cc['ref']=np.where(good,au.truth,'candidate_'+au.truth)
        A=make_data(au,cc,x,D['names'])
        sc=experiment(a,D,A,SPECS[0]);sc0=experiment(a,D,A,SPECS[0])
        need(np.array_equal(sc['train'],sc0['train']) and len(sc['folds'])==5,'resume scores')
        rr=eval_experiment(a,SPECS[0][0],(D,A),sc,0.)
        need(rr['ranking'][0]['groups']==n and len(rr['results'])>0,'end-to-end result')
        need(all(v['phase'] in ('OOF','AUDIT_DEV') for v in rr['metrics']),'report split')
    log('SELFTEST_OK V4T: full five-fold, held audit, resume, models, SVD, local routing, confidence, conflicts, clustering')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--uf',choices=('GO','SP'));ap.add_argument('--output',type=Path)
    ap.add_argument('--budget-min',type=int,default=300);ap.add_argument('--memory',default='8GB');ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--ml-threads',type=int,default=10);ap.add_argument('--trees',type=int,default=120)
    ap.add_argument('--max-rss-gib',type=float,default=24);ap.add_argument('--min-free-gib',type=float,default=5)
    ap.add_argument('--local-min',type=int,default=1200);ap.add_argument('--cluster-groups',type=int,default=20000)
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--check-dependencies',action='store_true');a=ap.parse_args();os.umask(0o077)
    if a.self_test:selftest();return
    if a.check_dependencies:legacy();log('DEPENDENCIES_OK V4T');return
    need(a.uf and a.output and 10<=a.budget_min<=1000 and 1<=a.ml_threads<=10 and a.sql_threads==1 and 40<=a.trees<=300
         and 300<=a.local_min<=10000 and 1000<=a.cluster_groups<=100000 and 3<=a.min_free_gib<=16 and 12<=a.max_rss_gib<=26,'arguments')
    a.mode=a.uf
    run(a)
if __name__=='__main__':main()
