#!/usr/bin/env python3
"""V4H: reuse V4G score, rank and rejector caches, never rebuild pairs.
Fast exact grouped counts for dense threshold grids, agreement and safe unions.
Numeric SVD on the complete eligible top-tuple/meta vector in the rejector;
fit scaling/SVD/models within GATE folds only. CAL already exposed: DEV only.
No new test, no publication/assignment of patient IDs.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,fcntl,json,time,gc,itertools,math
from pathlib import Path
from types import SimpleNamespace
import numpy as np,pandas as pd,joblib
from sklearn.preprocessing import StandardScaler
from sklearn.decomposition import TruncatedSVD
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v4g_escala as g
f=g.f;e=f.e;b=f.b;need=f.need;sha=f.sha;st=f.st;log=f.log
G_PIN='b5465cc837fcf01b82c07cb825c847750c7ad9a8096f76fdb852894fb8fece40'
F_PIN='e5b10514952144d8e1c6e190b6330b9d6817f8acb6ff585ae9f88a489a783c4a'
ZS=f.GATE+f.CAL
CONFIGS=('SVD_ALL_RF','SVD_ALL_HGB','SVD_ALL_ENS','SVD_ALL_ET','RAW_ALL_ET','RAW_ALL_RF')
VOTERS=CONFIGS[:4]
RULES=('ALL','DUAL','CLINICAL','UNIQUE','STRONG','POOL8')
COLS=['eid','truth','known','unknown_reason','best_ref','top_correct','score','margin','ncand','cep_n','union_n',
      'top_sex_match','top_gap_months','dual_top','cep_birth_top','clinical_top','comp_clinical','comp_precise',
      'top_last_regimens_j','top_last_dose_patterns_j','rank_agree','top_svd_available','top_svd_cos64']
# Fixed dense threshold grid, including the previously unexplored .998-.999 region.
CUT=np.unique(np.r_[np.arange(.90,.98,.002),np.arange(.98,.999,.00025),
                   np.arange(.999,1.,.000025),.99999,.999995,1.,.5,.8,.85,.99,.995,.998,.999,.9995,.9999])
PAIRS=(.5,.8,.95)
MARGINS=(.02,.10,.20,.30,.40,.55,.70)
class BudgetStop(Exception):pass
def check_budget(a):
    if time.monotonic()-a.start>=a.budget_min*60:raise BudgetStop()
def timed(a,stage,fn):
    start=time.monotonic();r=fn();dt=time.monotonic()-start
    a.timing.append({'run':a.run,'stage':stage,'seconds':round(dt,2)});b.save_tsv(a.output/'timing.tsv',a.timing)
    log('TIME',stage,round(dt,1));return r
def source(a,p):
    x=g.cached(SimpleNamespace(msha=a.gsha),p)
    need(x is not None,'missing V4G cache '+str(p));return x
def full_frames(a,name):
    frames={};meta=None
    for z in ZS:
        t,m=source(a,a.v4g/'private'/f'score_{name}_{z}.joblib')
        need(t.truth.is_unique and t.eid.is_unique,'scenario must contain one episode/group')
        need(meta is None or meta==m,'meta changed');meta=m
        frames[z]=t
    return frames,meta
def gate_parts(a,t,meta,obj):
    p={}
    for k in f.GATES[:3]:p[k]=f.gate_prob(a,t,meta,k,obj['models'][k])
    p['MIN']=np.minimum.reduce(list(p.values()));return p
def prepare(a,name):
    p=a.output/'private'/f'compact_{name}.joblib';old=g.cached(a,p)
    if old is not None:return old
    rr,meta=full_frames(a,name)
    obj=source(a,a.v4g/'private'/f'gate_{name}.joblib')
    need(obj['meta']==meta,'V4G gate meta changed')
    out={};i=0
    for z in ZS:
        t=rr.pop(z);n=len(t)
        s=t[[k for k in COLS if k in t]].copy()
        if z in f.GATE:
            for k in f.GATES:s['p_'+k]=obj['prob'][k][i:i+n]
            i+=n
        else:
            for k,pred in gate_parts(a,t,meta,obj).items():s['p_'+k]=pred
        out[z]=s;del t;gc.collect()
    need(i==len(obj['fold']) and all(i==len(obj['prob'][k]) for k in f.GATES),'OOF layout')
    g.save(a,p,out);return out
def compact(a,name):
    p=a.output/'private'/f'compact_{name}.joblib';r=g.cached(a,p);need(r is not None,'compact unavailable');return r
def votes(a):
    pp=a.output/'private'/'votes.joblib';old=g.cached(a,pp)
    if old is not None:return old
    out={z:{} for z in ZS}
    for k in VOTERS:
        rr=compact(a,k)
        for z,t in rr.items():out[z][k]=t.set_index('eid').best_ref
        del rr
    g.save(a,pp,out);return out
def augment_votes(rr,v):
    for z,t in rr.items():
        x=np.zeros(len(t),np.int8)
        for s in v[z].values():
            need(len(s)==len(t) and s.index.is_unique and t.eid.isin(s.index).all(),'target mismatch')
            r=s.reindex(t.eid).to_numpy()
            x+=(t.best_ref.notna()&t.best_ref.eq(pd.Series(r,index=t.index)).fillna(False)).to_numpy(np.int8)
        t['votes']=x
    return rr
def winterval(x,n):
    x=np.asarray(x,dtype=float);n=np.asarray(n,dtype=float)
    d=np.maximum(n,1);p=x/d;z=1.959963984540054
    mid=(p+z*z/(2*d))/(1+z*z/d);h=z*np.sqrt(np.maximum(0,p*(1-p)/d+z*z/(4*d*d)))/(1+z*z/d)
    return np.where(n>0,np.maximum(0,mid-h),0),np.where(n>0,np.minimum(1,mid+h),1)
class Counter:
    """Exact V4E metrics for one row per independent group within a scenario."""
    def __init__(self,t):
        need(t.truth.is_unique,'counter grain')
        self.t=t;self.kn=t.known.to_numpy(bool);self.good=t.top_correct.to_numpy(bool)
        self.nk=int(self.kn.sum());self.nu=len(t)-self.nk
        why=t.unknown_reason.astype(str).to_numpy()
        self.nat=(~self.kn)&(why=='NATURAL');self.masked=(~self.kn)&(why=='MASKED')
        self.nn=int(self.nat.sum());self.nm=int(self.masked.sum())
        self.cat=np.column_stack([self.good&self.kn,self.kn&~self.good,~self.kn,self.nat,self.masked]).astype('int8')
    def reduce(self,counts):
        ck,wk,wu,na,ma=np.asarray(counts).T
        n=ck+wk+wu;lo,_=winterval(ck,n);_,hi=winterval(wu,self.nu)
        precision=np.divide(ck,n,out=np.zeros_like(ck,dtype=float),where=n>0)
        r=ck/max(1,self.nk);q=wu/max(1,self.nu);w=wk/max(1,self.nk)
        if self.nn>=400:q=np.maximum(q,na/self.nn)
        if self.nm>=400:q=np.maximum(q,ma/self.nm)
        den=.05*(r+w)+.95*q
        pp=np.divide(.05*r,den,out=np.zeros_like(r,dtype=float),where=den>0)
        good=(n>=400)&(lo>=.99)&(precision>=.99)&(hi<=.01)&(self.nu>=400)&(self.nk>=400)&(pp>=.99)
        quality=np.minimum.reduce([precision/.99,lo/.99,.01/np.maximum(hi,1.e-12),n/400,
                      np.full_like(pp,self.nu/400),pp/.99])
        return good,quality,ck,wk+wu,pp
    def counts(self,mask,correct=None):
        if correct is None:return self.cat[mask].sum(axis=0)
        return np.array([(mask&self.kn&correct).sum(),(mask&self.kn&~correct).sum(),
                         (mask&~self.kn).sum(),(mask&self.nat).sum(),(mask&self.masked).sum()])
    def detail(self,mask,correct=None):
        t=self.t[['eid','truth','known','unknown_reason','top_correct']].copy()
        if correct is not None:t['top_correct']=correct
        return e.Eval(t).metrics(mask)
class Prefix:
    def __init__(self,c,scores,eligible):
        self.c=c;self.s=np.asarray(scores,dtype=float)
        ii=np.flatnonzero(eligible&np.isfinite(self.s)&(self.s>=CUT[0]))
        self.ix=ii[np.argsort(-self.s[ii],kind='stable')]
    def grid(self,base):
        ii=self.ix[base[self.ix]]
        n=np.searchsorted(-self.s[ii],-CUT,side='right')
        counts=np.vstack([np.zeros((1,5),np.int64),np.cumsum(self.c.cat[ii],axis=0,dtype=np.int64)])[n,:]
        return self.c.reduce(counts)
def policy(name,gate,rule,pair,margin,vote,cut):
    rep,subset,rank=name.split('_')
    return dict(config=name,representation=rep,subset=subset,rank=rank,gate=gate,scope='RECENT',rule=rule,
                pair_min=float(pair),margin_min=float(margin),vote_min=int(vote),gate_min=float(cut))
def mask(t,p):
    bm=f.mask_rule(t,p)
    return bm&(t.score.to_numpy()>=p['pair_min'])&(t.margin.to_numpy()>=p['margin_min'])&(
        t.votes.to_numpy()>=p['vote_min'])&(t['p_'+p['gate']].to_numpy()>=p['gate_min'])
def choose_grid(a,name,gate,rr):
    rep,_,rank=name.split('_');cs={z:Counter(t) for z,t in rr.items()}
    rules=RULES+('VOTE3',) if rank=='ENS' else RULES
    if rep=='SVD':rules+=('SVD0.7','SVD0.9','SVD0.97')
    seeds={r:{z:f.mask_rule(t,policy(name,gate,r,0,0,0,0)) for z,t in rr.items()} for r in rules}
    ps={z:Prefix(cs[z],rr[z]['p_'+gate],seeds['ALL'][z]) for z in ZS}
    chosen=[];total=0;passes=0
    # Selection is explicitly DEV: CAL previously exposed; all 6 scenarios
    # jointly screened, no independent test is reopened.
    for rule in rules:
        keep=[]
        for pair in PAIRS:
            for margin in MARGINS:
                for vote in (0,2,3,4):
                    mets={}
                    for z,t in rr.items():
                        m=seeds[rule][z]&(t.score.to_numpy()>=pair)&(t.margin.to_numpy()>=margin)&(t.votes.to_numpy()>=vote)
                        mets[z]=ps[z].grid(m)
                    ok=np.logical_and.reduce([x[0] for x in mets.values()])
                    qual=np.minimum.reduce([x[1] for x in mets.values()])
                    errors=np.sum([x[3] for x in mets.values()],axis=0)
                    nmin=np.minimum.reduce([x[2] for x in mets.values()])
                    late=mets['LATE_CAL'][2];pp=np.minimum.reduce([x[4] for x in mets.values()])
                    total+=len(CUT);passes+=int(ok.sum())
                    # Full criteria, near miss, and zero-error alternatives
                    # for later conflict-free union. Keep diverse rules.
                    keys=[np.lexsort((nmin,late,qual,ok))[-1],
                          np.lexsort((qual,nmin,late,ok))[-1],
                          np.lexsort((late,nmin,errors==0))[-1]]
                    for i in set(map(int,keys)):
                        if late[i]<=0:continue
                        p=policy(name,gate,rule,pair,margin,vote,CUT[i])
                        key=(bool(ok[i]),float(qual[i]),int(late[i]),int(nmin[i]),int(errors[i]),float(pp[i]))
                        keep.append((key,p))
        if keep:
            # best qualified/closest; best zero-errors; best recall among qualified
            for kf in (lambda x:(x[0][0],x[0][1],x[0][2]),
                       lambda x:(x[0][4]==0,x[0][3],x[0][2]),
                       lambda x:(x[0][0],x[0][2] if x[0][0] else x[0][1],x[0][3])):
                chosen.append(max(keep,key=kf)[1])
    rows=[];seen=set()
    for p in chosen:
        key=json.dumps(p,sort_keys=True)
        if key in seen:continue
        seen.add(key);mm={z:cs[z].detail(mask(t,p)) for z,t in rr.items()}
        rows.append({'policy':p,'metrics':mm,'pass':all(x['pass'] for x in mm.values())})
    return {'rows':rows,'grid':int(total),'grid_pass':int(passes),'config':name,'gate':gate}
def dense(a,name,gate,rr):
    path=a.output/'private'/f'grid_{name}_{gate}.json'
    if path.exists():
        j=e.loadj(path);need(j['manifest']==a.msha,'grid manifest');return j
    r=choose_grid(a,name,gate,rr);j={'manifest':a.msha,**r};e.atomic(path,j)
    log('GRID',name,gate,r['grid'],r['grid_pass']);return j
def numeric(x):
    x=np.asarray(x,dtype=np.float32);bad=~np.isfinite(x);return np.nan_to_num(x,nan=-1.,posinf=-1.,neginf=-1.),bad
def fit_transform(X,n=32):
    x,miss=numeric(X);cols=miss.any(axis=0)
    scale=StandardScaler().fit(x);zz=np.clip(scale.transform(x),-10,10).astype('float32')
    zz=np.column_stack([zz,miss[:,cols].astype('float32')])
    sv=TruncatedSVD(n_components=min(n,zz.shape[1]-1,zz.shape[0]-1),n_iter=5,random_state=36226).fit(zz)
    return dict(scale=scale,svd=sv,missing=cols)
def transform(X,tr):
    raw,miss=numeric(X);z=np.clip(tr['scale'].transform(raw),-10,10).astype('float32')
    z=np.column_stack([z,miss[:,tr['missing']].astype('float32')])
    # All original numeric attributes remain in learner, augmented by latent
    # components; no feature selection and no raw identifiers or labels.
    return np.column_stack([raw,tr['svd'].transform(z).astype('float32')])
def hgb():
    return HistGradientBoostingClassifier(max_iter=140,learning_rate=.07,max_leaf_nodes=31,min_samples_leaf=50,
           l2_regularization=6,early_stopping=False,random_state=36226)
def latent_fit(a,X,y,kn,why):
    need(y.sum()>=100 and (y==0).sum()>=100 and kn.sum()>=100 and (~kn).sum()>=100,'latent fit classes')
    need((y[kn]==0).sum()>=50,'known incorrect class')
    with threadpool_limits(limits=a.ml_threads):
        tr=fit_transform(X);xx=transform(X,tr);w=np.where(kn,1.,np.where(why=='NATURAL',24.,12.))
        m=hgb().fit(xx,y,sample_weight=w)
        op=(hgb().fit(xx,kn.astype('int8'),sample_weight=w),hgb().fit(xx[kn],y[kn]))
    return {'tr':tr,'binary':m,'open':op}
def latent_pred(a,X,obj):
    with threadpool_limits(limits=a.ml_threads):
        x=transform(X,obj['tr']);z=obj['binary'].predict_proba(x)[:,1]
        k,c=obj['open'];p=k.predict_proba(x)[:,1]*c.predict_proba(x)[:,1]
    return {'NUM':z,'NUMOPEN':p,'NUMMIN':np.minimum(z,p)}
def latent(a,name,rr,v):
    pp=a.output/'private'/f'latent_{name}.joblib';old=g.cached(a,pp)
    if old is not None:return old
    frames,meta=full_frames(a,name);need(not set(meta)&{'eid','truth','ref','best_ref','known','top_correct','unknown_reason'},'unsafe latent input')
    # Rankers were fitted exclusively on FIT. Cross-ranker agreement uses no
    # GATE outcome, unlike stacking previously trained OOF rejector scores.
    for z,t in frames.items():
        t['votes']=rr[z].votes.to_numpy()
        need(t.eid.equals(rr[z].eid),'latent alignment')
    meta=meta+['votes']
    train=pd.concat([frames[z] for z in f.GATE],ignore_index=True)
    X=train[meta].to_numpy(dtype=np.float32);y=train.top_correct.to_numpy(np.int8)
    kn=train.known.to_numpy(bool);why=train.unknown_reason.astype(str).to_numpy()
    eligible=train.best_ref.notna().to_numpy()
    prob={k:np.full(len(train),np.nan) for k in ('NUM','NUMOPEN','NUMMIN')}
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(X,groups=train.truth)):
        # Each fold fits scaler, SVD and classifiers only on training groups.
        need(set(train.truth.iloc[tr]).isdisjoint(train.truth.iloc[va]),'latent fold overlap')
        mark=a.output/'private'/f'latent_{name}_fold{i}.joblib';old=g.cached(a,mark)
        if old is None:
            check_budget(a)
            tt=tr[eligible[tr]];vv=va[eligible[va]]
            obj=latent_fit(a,X[tt],y[tt],kn[tt],why[tt])
            pred=latent_pred(a,X[vv],obj);old={'va':vv,'pred':pred};g.save(a,mark,old);del obj
        vv=old['va']
        need(np.array_equal(vv,va[eligible[va]]),'latent OOF ordering')
        for k in prob:prob[k][vv]=old['pred'][k]
        log('LATENT_FOLD',name,i,len(tr),len(va));gc.collect()
    modelpath=a.output/'private'/f'latent_model_{name}.joblib'
    saved=g.cached(a,modelpath)
    if saved is None:
        check_budget(a);obj=latent_fit(a,X[eligible],y[eligible],kn[eligible],why[eligible])
        g.save(a,modelpath,{'model':obj,'meta':meta})
    else:
        need(saved['meta']==meta,'latent model meta');obj=saved['model']
    out={};i=0
    for z in ZS:
        t=frames.pop(z);n=len(t)
        if z in f.GATE:
            out[z]={k:p[i:i+n] for k,p in prob.items()};i+=n
        else:
            sel=t.best_ref.notna().to_numpy();out[z]={k:np.full(n,np.nan) for k in prob}
            if sel.any():
                pr=latent_pred(a,t.loc[sel,meta].to_numpy(dtype=np.float32),obj)
                for k,p in pr.items():out[z][k][sel]=p
        del t;gc.collect()
    need(i==len(train),'latent OOF length')
    g.save(a,pp,out);return out
def with_latent(a,name,rr):
    pp=a.output/'private'/f'latent_{name}.joblib';obj=g.cached(a,pp)
    if obj is not None:
        for z,t in rr.items():
            for k,p in obj[z].items():t['p_'+k]=p
    return rr
def score_row(row):
    mm=row['metrics'];q=e.qmetric(mm);late=mm['LATE_CAL']['correct'];nmin=min(x['correct'] for x in mm.values())
    errors=sum(x['accepted']-x['correct'] for x in mm.values())
    return (row['pass'],late if row['pass'] else q,q,nmin,-errors)
def shortlist(rows,k=24):
    # Diversify by underlying ranker/gate and include zero-error paths
    # that can complement RF without lowering the precision gate.
    rows=[r for r in rows if isinstance(r['policy'],dict)]
    best={}
    for r in rows:
        p=r['policy'];key=(p['config'],p['gate'])
        if key not in best or score_row(r)>score_row(best[key]):best[key]=r
    cand=sorted(best.values(),key=score_row,reverse=True)
    z=[r for r in rows if score_row(r)[4]==0]
    z=sorted(z,key=lambda r:(score_row(r)[3],r['metrics']['LATE_CAL']['correct']),reverse=True)
    out=[];seen=set();per={}
    for r in z+cand+sorted(rows,key=score_row,reverse=True):
        p=r['policy'];s=json.dumps(p,sort_keys=True);c=p['config']
        if s in seen or per.get(c,0)>=4:continue
        out.append(r);seen.add(s);per[c]=per.get(c,0)+1
        if len(out)>=k:break
    return out
def union_data(a,rows,v):
    # Load compact frames once per relevant configuration, align by eid,
    # check identical gold labels and preserve accepted pair reference.
    by={};canonical=None;arr=[]
    for row in rows:
        p=row['policy'];name=p['config']
        if name not in by:by[name]=with_latent(a,name,augment_votes(compact(a,name),v))
        rr=by[name]
        if canonical is None:canonical={z:t[['eid','truth','known','unknown_reason','top_correct']].copy() for z,t in rr.items()}
        o={}
        for z,t in rr.items():
            idx=t.set_index('eid').reindex(canonical[z].eid)
            c=canonical[z];need(np.array_equal(idx.truth.to_numpy(),c.truth.to_numpy()) and
                 np.array_equal(idx.known.to_numpy(),c.known.to_numpy()) and
                 np.array_equal(idx.unknown_reason.to_numpy(),c.unknown_reason.to_numpy()),'union labels differ')
            ii=t.set_index('eid').index.get_indexer(c.eid);need((ii>=0).all(),'union alignment')
            m=mask(t,p)[ii]
            o[z]=(m,idx.best_ref.to_numpy(),idx.top_correct.to_numpy(bool))
        arr.append(o)
    del by;gc.collect()
    return {z:Counter(t) for z,t in canonical.items()},arr
def combine(items,z):
    m,ref,ok=items[0][z];accepted=m.copy();choice=ref.copy();correct=ok.copy();conflict=np.zeros(len(m),bool)
    for a,r,c in [x[z] for x in items[1:]]:
        both=accepted&a
        # Only compare non-null accepted references; no object-array null
        # equality is interpreted as a match.
        ii=np.flatnonzero(both)
        if len(ii):conflict[ii]|=choice[ii]!=r[ii]
        new=a&~accepted;choice[new]=r[new];correct[new]=c[new];accepted|=a
    return accepted&~conflict,correct,int(conflict.sum())
def unions(a,rows,v):
    chosen=shortlist(rows);need(len(chosen)>0,'empty union shortlist')
    cs,arr=union_data(a,chosen,v);ranked=[];total=0
    def assess(ids):
        nonlocal total
        total+=1;items=[arr[i] for i in ids];mm={};conf=0
        for z in ZS:
            m,ok,n=combine(items,z);conf+=n
            mm[z]=cs[z].reduce(cs[z].counts(m,ok))
        ok=all(bool(x[0]) for x in mm.values());q=min(float(x[1]) for x in mm.values())
        late=int(mm['LATE_CAL'][2]);err=sum(int(x[3]) for x in mm.values());mn=min(int(x[2]) for x in mm.values())
        return ((ok,late if ok else q,q,mn,-err),ids,conf)
    for i,j in itertools.combinations(range(len(chosen)),2):
        if chosen[i]['policy']['config']==chosen[j]['policy']['config']:continue
        ranked.append(assess((i,j)))
    top=sorted(ranked,reverse=True)[:10];seen=set()
    for _,ids,_ in top:
        for i in range(len(chosen)):
            if i in ids:continue
            x=tuple(sorted(ids+(i,)))
            if x not in seen:ranked.append(assess(x));seen.add(x)
    out=[]
    for _,ids,conf in sorted(ranked,reverse=True)[:20]:
        items=[arr[i] for i in ids];metrics={}
        for z in ZS:
            mask0,ok,_=combine(items,z);metrics[z]=cs[z].detail(mask0,ok)
        out.append({'policy':[chosen[i]['policy'] for i in ids],'metrics':metrics,'pass':all(x['pass'] for x in metrics.values()),'conflicts_rejected':conf})
    log('UNION',total,'shortlist',len(chosen));return out,total
def report(a,rows,grids,phase,union_count=0):
    if not rows:return
    ranked=sorted(rows,key=score_row,reverse=True);s=[]
    for r in ranked:
        m=r['metrics'];late=m['LATE_CAL'];s.append(dict(policy_json=json.dumps(r['policy'],sort_keys=True),
            approved_dev=r['pass'],passed_scenarios=sum(x['pass'] for x in m.values()),min_ppv05=min(x['shift']['ppv']['0.05'] for x in m.values()),
            min_accepted=min(x['accepted_groups'] for x in m.values()),late_correct=late['correct'],late_errors=late['accepted']-late['correct'],
            all_errors=sum(x['accepted']-x['correct'] for x in m.values()),metrics_json=json.dumps(m,sort_keys=True)))
    b.save_tsv(a.output/'experimentos.tsv',s)
    b.save_tsv(a.output/'grade.tsv',[{k:x[k] for k in ('config','gate','grid','grid_pass')} for x in grids])
    zero=[r for r in ranked if score_row(r)[4]==0]
    status=dict(status=phase,production_assignments=0,test_consumed=False,independent_test_required=True,
        fresh_late_groups=0,config_gates=len(grids),screened_thresholds=sum(x['grid'] for x in grids),unions=union_count,
        dev_pass=sum(r['pass'] for r in rows),winner=ranked[0],best_zero_errors=max(zero,key=lambda r:(min(m['correct'] for m in r['metrics'].values()),r['metrics']['LATE_CAL']['correct'])) if zero else None,
        elapsed_minutes=round((time.monotonic()-a.start)/60,2),warning='All GATE/CAL cohorts already used for development. No independent homologation. No PID assignments.')
    e.atomic(a.output/'status.json',status)
    log('STATUS',phase,'dev_pass',status['dev_pass'],'late_correct',ranked[0]['metrics']['LATE_CAL']['correct'])
def selftest():
    n=2200;rng=np.random.default_rng(2);kn=rng.random(n)>.4;good=kn&(rng.random(n)>.1)
    t=pd.DataFrame({'eid':['E'+str(i) for i in range(n)],'truth':['T'+str(i) for i in range(n)],
        'known':kn,'top_correct':good,'unknown_reason':np.where(kn,'KNOWN',np.where(rng.random(n)>.5,'NATURAL','MASKED'))})
    c=Counter(t);s=rng.random(n);base=rng.random(n)>.2;pp=Prefix(c,s,base);grid=pp.grid(base)
    for j in (0,len(CUT)//2,len(CUT)-1):
        m=base&(s>=CUT[j]);r=c.detail(m);need(bool(grid[0][j])==r['pass'] and abs(float(grid[4][j])-r['shift']['ppv']['0.05'])<1.e-10,'prefix metrics')
    X=rng.normal(size=(n,50)).astype('float32');X[::9,4]=np.nan;tr=fit_transform(X);need(transform(X,tr).shape==(n,82),'numeric SVD')
    x={'Z':(np.array([1,1,0],bool),np.array(['a','x','z']),np.array([1,0,0],bool))}
    y={'Z':(np.array([1,1,1],bool),np.array(['a','y','b']),np.array([1,0,1],bool))}
    m,ok,c=combine([x,y],'Z');need(m.tolist()==[True,False,True] and c==1,'union conflict')
    log('SELFTEST_OK V4H: fast grouped counts, numeric SVD, conflict-free union')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--v4g',type=Path,default=Path('/dados/abertos/suslabx/state/identity/pid_v4g_20261222'))
    ap.add_argument('--output',type=Path);ap.add_argument('--ml-threads',type=int,default=6);ap.add_argument('--budget-min',type=int,default=120)
    ap.add_argument('--latent',type=int,choices=(0,1,2),default=2);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify();need(sha(f.__file__)==F_PIN and sha(g.__file__)==G_PIN,'upstream pin')
    if a.self_test:selftest();return
    need(a.output and a.output.resolve()!=a.v4g.resolve() and 1<=a.ml_threads<=16 and a.budget_min>=10,'configuration')
    a.start=time.monotonic();a.timing=[];a.run=str(int(time.time()))
    j=e.loadj(a.v4g/'status.json');need(j['status']=='V4G_COMPLETE' and j['production_assignments']==0 and j['fresh_late']['groups']==0,'unexpected V4G status')
    a.gsha=sha(a.v4g/'manifest.json');need(e.loadj(a.v4g/'manifest.json')['code']==G_PIN,'V4G manifest pin')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700);(a.output/'private').mkdir(exist_ok=True,mode=0o700)
    with (a.v4g/'.lock').open('rb') as src,(a.output/'.lock').open('a') as l:
        fcntl.flock(src,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(l,fcntl.LOCK_EX|fcntl.LOCK_NB)
        mf=a.output/'manifest.json';fp={'code':sha(__file__),'v4g_manifest':a.gsha,'v4g_status':sha(a.v4g/'status.json'),
            'ml_threads':a.ml_threads,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        if mf.exists():need(e.loadj(mf)==fp,'V4H manifest changed')
        else:e.atomic(mf,fp)
        a.msha=sha(mf);old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
        timing=a.output/'timing.tsv'
        if timing.exists():a.timing=pd.read_csv(timing,sep='\t',dtype={'run':str}).to_dict('records')
        for name in CONFIGS:timed(a,'CACHE_'+name,lambda name=name:prepare(a,name))
        vv=votes(a);rows=[];grids=[]
        expired=lambda:time.monotonic()-a.start>=a.budget_min*60
        # Stage A: cached models; check soft budget between completed grids.
        for name in CONFIGS:
            rr=augment_votes(compact(a,name),vv)
            for gate in f.GATES:
                mark=a.output/'private'/f'grid_{name}_{gate}.json'
                if expired() and not mark.exists():break
                r=timed(a,'GRID_'+name+'_'+gate,lambda:dense(a,name,gate,rr));rows+=r['rows'];grids.append(r)
            del rr;gc.collect()
            if rows:report(a,rows,grids,'V4H_CACHE')
        if rows:
            u,n=timed(a,'UNIONS_CACHE',lambda:unions(a,rows,vv));report(a,rows+u,grids,'V4H_CACHE_UNIONS',n)
        else:
            e.atomic(a.output/'status.json',{'status':'V4H_BUDGET_BEFORE_GRID','production_assignments':0});return
        # Stage B: no materialization of pairs; only top tuple/meta matrix.
        added=False
        for name in ('SVD_ALL_RF','SVD_ALL_HGB')[:a.latent]:
            if expired():break
            rr=augment_votes(compact(a,name),vv)
            try:pr=timed(a,'LATENT_'+name,lambda:latent(a,name,rr,vv))
            except BudgetStop:
                log('BUDGET_STOP_BEFORE_NEXT_FOLD',name);del rr;gc.collect();break
            for z,t in rr.items():
                for k,p in pr[z].items():t['p_'+k]=p
            for gate in ('NUM','NUMOPEN','NUMMIN'):
                r=timed(a,'GRID_'+name+'_'+gate,lambda:dense(a,name,gate,rr));rows+=r['rows'];grids.append(r)
            added=True;del rr,pr;gc.collect();report(a,rows,grids,'V4H_LATENT')
        if added:u,n=timed(a,'UNIONS_FINAL',lambda:unions(a,rows,vv))
        report(a,rows+u,grids,'V4H_COMPLETE' if not expired() else 'V4H_BUDGET_STOP',n)
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
