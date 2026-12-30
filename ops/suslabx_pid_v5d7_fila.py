#!/usr/bin/env python3
"""Bounded, predeclared V5D7/V5D8 experiments after V5D6.
V7: scores of SAME selected candidate; no implied cross-track identity.
V8: fresh pair classifiers on existing numeric V5D5 shortlist, no retrieval.
GATE and CAL are exposed DEV. Never read TEST, production or raw identifiers.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,contextlib,gc,json,time,tarfile
from pathlib import Path
import numpy as np
import pandas as pd
from scipy.special import expit,logit
from sklearn.ensemble import ExtraTreesClassifier,HistGradientBoostingClassifier
from sklearn.linear_model import SGDClassifier,LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.decomposition import TruncatedSVD
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d6_contraste as s
m=s.m;o=s.o;h=s.h;d=s.d;b=s.b;t=s.t;v=s.v;d5=s.d5
need=s.need;sha=s.sha;read=s.read;atomic=s.atomic;log=s.log;identity=s.identity
PIN6='cadc2a485637b4e4f96a712789d2dc2119b1a54e711483dcbc4f3179e79f2d7e'
SCOPE='REEXPOSED_DEV_ONLY'
RANK={
    'pipeta':('SGD_RAW','SGD_REL','SGD_CONTRAST','SGD_SVD','LOGIT_REL'),
    'bureta':('HGB_RAW','HGB_REL','HGB_HARD','ET_REL','HGB_SVD','HGB_CONTRAST')
}
FIELDS=('gap_months','birth_gap','sex_match','cep_overlap_n','cep_present','base_present',
        'last_meds_j','last_cids_j','meds_j','cids_j','v3_present')
def guard(a):h.guard(a)
def status(a,st,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=st,series=a.series,mode=a.mode,scope=SCOPE,uf='SP',
      test_consumed=False,independent_test_required=True,production_assignments=0,
      elapsed_minutes=round((time.monotonic()-a.start)/60,2),**a.progress))
def rank_score(x,ref):
    z=np.full(len(x),-1.,float);ok=x>=0
    if len(ref):z[ok]=np.searchsorted(ref,x[ok],side='right')/len(ref)
    return z
def fit_cdf(x):
    return np.sort(np.asarray(x,float)[np.asarray(x)>=0])
def groups(T,top,mode):
    g=np.digitize(top['gap'],[7,13,25]).astype(str)
    if mode=='GAP':return g
    if mode=='DENSITY':
        return np.array([f'{x}:{int(y)}:{int(z)}' for x,y,z in zip(g,top['pool'],top['dual']&top['clinical'])])
    if mode=='PCDT':
        fs=[(k,set(vv)) for k,vv in sorted(t.FAM.items())]
        out=[]
        for pc in T.pcdts:
            st=set(t.normalized_pc(pc));z=[k for k,u in fs if st&u]
            out.append(z[0] if len(z)==1 else 'MULTIPLE' if z else 'OTHER')
        return np.asarray(out)
    raise ValueError(mode)
def fit_conditional(x,grp):
    return dict(global_ref=fit_cdf(x),refs={str(k):fit_cdf(x[grp==k]) for k in np.unique(grp) if ((grp==k)&(x>=0)).sum()>=1000})
def conditional(x,grp,ref):
    z=rank_score(x,ref['global_ref'])
    for k,q in ref['refs'].items():
        ix=grp==k;z[ix]=rank_score(x[ix],q)
    return z
def combos(scores,ref,choice):
    r={k:rank_score(p,ref[k]) for k,p in scores.items()};allmat=np.column_stack(list(r.values()))
    good=(allmat>=0).all(1)
    # All models score the same frozen primary candidate, NOT cross-track votes.
    out={}
    def add(name,ks):
        mat=np.column_stack([r[k] for k in ks])
        out[name+'_MEAN']=np.where(good,mat.mean(1),-1.)
        out[name+'_VETO']=np.where(good,mat.min(1),-1.)
    add('ALL',list(r))
    ks=[k for k in r if 'CONTRAST' in k or 'HARD24' in k or 'LOGIT_PAIR' in k]
    if len(ks)>=2:add('CONTRAST',ks)
    add('TOP3',choice)
    out['ALL_GEOMETRIC']=np.where(good,np.exp(np.log(np.maximum(allmat,1e-8)).mean(1)),-1.)
    out['ALL_MEDIAN']=np.where(good,np.median(allmat,axis=1),-1.)
    return out
def learn_combo(T,top,scores,choice):
    refs={k:fit_cdf(x) for k,x in scores.items()}
    P=combos(scores,refs,choice);cf={}
    for name in ('ALL_MEAN','TOP3_MEAN','TOP3_VETO'):
        for mode in ('GAP','DENSITY','PCDT'):
            g=groups(T,top,mode);q=fit_conditional(P[name],g)
            cf[name+'__'+mode]=(name,mode,q)
    return dict(refs=refs,choice=choice,conditional=cf)
def predict_combo(T,top,scores,model):
    P=combos(scores,model['refs'],model['choice'])
    for name,(base,mode,q) in model['conditional'].items():P[name]=conditional(P[base],groups(T,top,mode),q)
    return P
def common_fp(a,extra):
    return json.loads(json.dumps(dict(code=sha(__file__),series=a.series,mode=a.mode,scope=SCOPE,
        packages=d5.versions(),**extra),sort_keys=True))
def get_v6(a):
    fp=s.validate_parent(a);vf=s.guard_fp(a,fp)
    st=read(a.v6/'status.json')
    need(st['status']=='V5D6_COMPLETE' and st['test_consumed'] is False and
        st['production_assignments']==0 and read(a.v6/'manifest.json')==vf,'V5D6 complete exact lineage')
    return fp,vf
def v6_role(a,fp,role):
    # Replay only derived context and compact data. Reuse V6 density
    # checkpoint read-only, never rebuild or alter a previous output.
    from copy import copy
    x=copy(a);x.private=a.v6/'private'
    if a.mode=='legacy':
        pp=x.private/(role+'_density.joblib')
        need(pp.is_file() and pp.with_suffix('.json').is_file(),'V6 density missing')
    return s.role_data(x,fp,role)
def gate_scores(a,vf,T,tr,configs):
    P={};n=len(T)
    for cfg in configs:
        p=np.full(n,-1.);seen=np.zeros(n,np.int8)
        for fold in range(5):
            r=b.load_file(a.v6/'private'/(tr+'__'+cfg+f'_fold{fold}.joblib'),vf)
            need(r is not None,'V6 OOF missing fold')
            ix=np.asarray(r['ix'],int)
            need(((ix>=0)&(ix<n)).all() and len(np.unique(ix))==len(ix),'OOF indices')
            p[ix]=r['p'];seen[ix]+=1
        need((seen==1).all() and np.isfinite(p).all(),'OOF coverage')
        P[cfg]=p
    return P
def choose3(a,vf,tr,configs):
    # Rank configs only by GATE, never CAL results.
    choices=[]
    for cfg in configs:
        r=b.load_file(a.v6/'private'/(tr+'__'+cfg+'_gate.joblib'),vf)
        need(r is not None,'V6 frozen model')
        ms=[x for x in r['metrics'] if x['tier']=='DIAG_MAX_BOUND' and x['policy_selected']]
        key=(ms[0]['projected_ppv_l95_05'],ms[0]['correct']) if ms else (0.,0)
        choices.append((key,cfg));del r
    return [cfg for _,cfg in sorted(choices,reverse=True)[:3]]
def cal_scores(a,vf,ob,T,tr,configs,C,S,cn,raw):
    P={};Q={}
    for cfg in configs:
        guard(a);r=b.load_file(a.v6/'private'/(tr+'__'+cfg+'_gate.joblib'),vf)
        need(r is not None,'V6 model')
        X=s.matrix(T,ob['top'],cfg,C,cn,raw);Z=s.matrix(T,ob['stress'],cfg,S,cn,raw)
        P[cfg]=s.predict(a,X,ob['top'],r['model']);Q[cfg]=s.predict(a,Z,ob['stress'],r['model'])
        del X,Z,r;gc.collect()
    return P,Q
def policy(a,T,top,p):
    ps,_=o.search(a,T,top,p);ps['DIAG_MAX_BOUND']=s.best_bound(a,T,top,p)
    return ps
def stratify(T,top,p,ps,tr,name):
    rows=[]
    for mode in ('GAP','DENSITY','PCDT'):
        g=groups(T,top,mode)
        for key in np.unique(g):
            ix=np.flatnonzero(g==key)
            for tier in ('GOLD','SCREEN','PRATA99','DIAG_MAX_BOUND'):
                if ps.get(tier) is None:continue
                z=o.apply(top,p,ps[tier])
                rows.append(dict(track=tr,variant=name,stratification=mode,stratum=key,tier=tier,
                                 **t.met(T.iloc[ix],z[ix],top['good'][ix])))
    return rows
def save_tables(a,**tables):
    for name,rows in tables.items():
        if rows:v.save_tsv(a.output/(name+'.tsv'),rows)
def summarize(a,rows):
    return dict(gold_dev=[x for x in rows if x['tier']=='GOLD' and x['criteria_pass']],
      screen_dev=[x for x in rows if x['tier']=='SCREEN' and x['criteria_pass']],
      diagnostic=max((x for x in rows if x['tier']=='DIAG_MAX_BOUND' and x['policy_selected']),
                     key=lambda x:x['projected_ppv_l95_05'],default=None),
      warning='Repeated DEV; conditional transforms are diagnostics. No independent test or write.')
def v7(a):
    fp,vf=get_v6(a)
    f=common_fp(a,dict(parent=sha(a.parent/'manifest.json'),v6=sha(a.v6/'manifest.json'),
        parent_freeze=sha(a.v6/'freeze_dev.json'),
        rank_markers={p.name:sha(p) for p in sorted((a.v6/'private').glob('*_gate.json'))},
        fold_markers={p.name:sha(p) for p in sorted((a.v6/'private').glob('*_fold*.json'))}))
    d.bind(a.output/'manifest.json',f)
    G,_,_,C,S,cn=v6_role(a,fp,'GATE');basecn=cn.copy()
    gateids=set(G[fp['tracks'][0]]['T'].truth)
    todo={tr:[cfg for tr0,cfg in vf['plan'] if tr0==tr] for tr in fp['tracks']}
    rows=[];selectors=[];samples=[];frozen={}
    for tr,ob in G.items():
        guard(a);T=ob['T'];top=ob['top'];path=a.private/(tr+'_gate.joblib')
        status(a,'V5D7_RUNNING',stage='GATE',active=tr,done=len(frozen),planned=len(todo))
        rec=b.load_file(path,f)
        if rec is None:
            P=gate_scores(a,vf,T,tr,todo[tr]);model=learn_combo(T,top,P,choose3(a,vf,tr,todo[tr]));Q=predict_combo(T,top,P,model)
            ps={};met=[]
            for name,p in Q.items():
                guard(a);ps[name]=policy(a,T,top,p);rr,_=s.eval_rows(T,top,p,'GATE',tr,name,ps[name]);met.extend(rr)
                log('V7_GATE',tr,name,len(ps))
            rec=dict(model=model,policies=ps,metricas=met);b.checkpoint_file(path,rec,f)
        frozen[tr]=rec['policies'];rows.extend(rec['metricas'])
        for name,ps in rec['policies'].items():
            selectors.extend(dict(track=tr,variant=name,tier=k,policy=json.dumps(z,sort_keys=True)) for k,z in ps.items())
        k,n,m0=t.reasons(T);samples.append(dict(track=tr,phase='GATE',groups=len(k),known=int(k.sum()),natural_unknown=int(n.sum()),masked_unknown=int(m0.sum())))
        save_tables(a,metricas_gate=rows,seletores=selectors,amostragem=samples)
        del rec;gc.collect()
    d.bind(a.output/'freeze_dev.json',dict(scope=SCOPE,policies=frozen))
    del G,C,S;gc.collect()
    H,_,_,C,S,cn=v6_role(a,fp,'CAL')
    need(basecn==cn and set(H[fp['tracks'][0]]['T'].truth).isdisjoint(gateids),'CAL grain')
    raw=next(iter(read(m.EXPORT/'bundle.json')['blocks'].values()))['names'] if a.mode=='legacy' else None
    mets=[];pcs=[];stress=[];strata=[];count=0
    for tr,ob in H.items():
        status(a,'V5D7_RUNNING',stage='CAL',active=tr,done=len(frozen),cal_completed=count)
        T=ob['T'];top=ob['top'];cf=ob['stress'];path=a.private/(tr+'_cal.joblib')
        rec=b.load_file(path,f)
        if rec is None:
            rr=b.load_file(a.private/(tr+'_gate.joblib'),f)
            P,Q=cal_scores(a,vf,ob,T,tr,todo[tr],C,S,cn,raw)
            P=predict_combo(T,top,P,rr['model']);Q=predict_combo(T,cf,Q,rr['model'])
            L=[];J=[];K=[];U=[]
            for name,p in P.items():
                guard(a);ps=rr['policies'][name];mm,pc=s.eval_rows(T,top,p,'CAL',tr,name,ps)
                L.extend(mm);J.extend(pc);K.extend(o.stress_rows(T,top,p,cf,Q[name],tr,name,{'LONG':ps}))
                U.extend(stratify(T,top,p,ps,tr,name));log('V7_CAL',tr,name)
            rec=dict(metricas=L,pcdt=J,stress=K,strata=U);b.checkpoint_file(path,rec,f)
        mets.extend(rec['metricas']);pcs.extend(rec['pcdt']);stress.extend(rec['stress']);strata.extend(rec['strata']);count+=1
        kk,nn,mm=t.reasons(T);samples.append(dict(track=tr,phase='CAL',groups=len(kk),known=int(kk.sum()),natural_unknown=int(nn.sum()),masked_unknown=int(mm.sum())))
        save_tables(a,metricas=mets,pcdt=pcs,desconhecidos_stress=stress,estratos=strata,amostragem=samples,
                    ranking=[r for r in mets if r['policy_selected']])
        del rec;gc.collect()
    status(a,'V5D7_COMPLETE',stage='COMPLETE',done=len(frozen),cal_completed=count,**summarize(a,mets))
def relative(ep,X,n,names):
    cols=[];extra=[]
    for k in FIELDS:
        if k not in names:continue
        x=X[:,names.index(k)].astype(float)
        stats=s.group_stats(ep,x[:,None],n)
        mu=stats[ep,1];sd=stats[ep,2]
        cols.extend([mu,sd,np.clip((x-mu)/np.maximum(sd,.05),-20,20)])
        extra.extend([k+'__group_mean',k+'__group_sd',k+'__relative'])
    cols.append(np.log1p(np.bincount(ep,minlength=n)[ep]));extra.append('log_candidates')
    return np.column_stack(cols).astype(np.float32),extra
def pair_data(a,role,bundle):
    # Numeric-only D5 export, one target/person; schema equality and SHA
    # from m.verify_export. Read once per role; all classifiers reuse it.
    db=b.con(a,memory='5GB',threads=1);ts=[];xs=[];es=[];ys=[];off=0;names=None;rn=None
    try:
        for key,z in sorted(bundle['blocks'].items()):
            if z['role']!=role:continue
            guard(a);folder=m.EXPORT/key
            T=db.execute(f'SELECT * FROM {m.pq([folder/"targets.parquet"])} ORDER BY gid').fetchdf()
            P=db.execute(f'SELECT * FROM {m.pq([folder/"pairs.parquet"])} ORDER BY gid,ord').fetchdf()
            need(len(T)==z['people'] and len(P)==z['pairs'] and T.gid.is_unique and not P.duplicated(['gid','ord']).any(),'pair grain')
            T['eid']=T['truth']=key+':'+T.gid.astype(str);T['scenario']=role+'_LONG'
            T['known']=T.known.astype(bool);T['pcdts']=T.pcdts.map(t.normalized_pc)
            ep=pd.Index(T.gid).get_indexer(P.gid);yy=P.y.to_numpy(bool)
            need((ep>=0).all() and not np.any(yy&~T.known.to_numpy()[ep]) and np.bincount(ep,weights=yy,minlength=len(T)).max()<=1,'pair labels')
            px,pn=t.pc_features(T);names0=z['names']+pn;need(names is None or names==names0,'pair schema');names=names0
            raw=s.clean(P[z['names']].to_numpy(np.float32));X=np.column_stack((raw,px[ep])).astype(np.float32,copy=False)
            R,rn0=relative(ep,X,len(T),names);need(rn is None or rn==rn0,'relative schema');rn=rn0
            xs.append(np.column_stack((X,R)));es.append((ep+off).astype(np.int32));ys.append(yy);ts.append(T)
            off+=len(T);log('V8_CACHE_BLOCK',role,key,len(T),len(P))
            del P,T,ep,yy,X,R,raw,px;gc.collect()
    finally:db.close()
    T=pd.concat(ts,ignore_index=True);X=np.concatenate(xs);ep=np.concatenate(es);y=np.concatenate(ys)
    need(off==s.COUNTS[role] and T.truth.is_unique,'role total')
    names0=names+rn;t.safe_features(names0)
    return dict(t=T,X=X,ep=ep,y=y,names=names0,raw_n=len(names))
def sample_pairs(D,tr,hard,seed):
    n=len(D['t']);use=np.zeros(n,bool);use[tr]=True
    ep=D['ep'];y=D['y'];pos=np.flatnonzero(use[ep]&y);neg=np.flatnonzero(use[ep]&~y)
    rng=np.random.default_rng(seed);key=rng.random(len(neg))
    if hard:
        # Domain-based hard negatives; not truth-based feature engineering.
        for col,f in [('sex_match',1.),('cep_overlap_n',.6),('last_meds_j',1.),('last_cids_j',1.),('birth_gap',-0.3)]:
            if col in D['names']:key+=f*np.clip(D['X'][neg,D['names'].index(col)],-10,10)
    order=neg[np.lexsort((-key,ep[neg]))];gg=ep[order]
    starts=np.maximum.accumulate(np.where(np.r_[True,gg[1:]!=gg[:-1]],np.arange(len(gg)),0)) if len(gg) else np.empty(0,int)
    neg=order[np.arange(len(order))-starts<4]
    return np.sort(np.r_[pos,neg])
def rankfit(a,D,train,cfg,seed):
    sel=np.arange(D['raw_n'] if cfg.endswith('_RAW') else D['X'].shape[1]);ep=D['ep'];y=D['y']
    ix=sample_pairs(D,train,'HARD' in cfg or 'CONTRAST' in cfg,seed)
    X=D['X'][np.ix_(ix,sel)];Y=y[ix];need(Y.sum()>=40 and (~Y).sum()>=40,'rank fit support')
    kn,na,ma=t.reasons(D['t'])
    K=np.bincount(ep[ix],minlength=len(kn));w=np.where(Y,1.,np.where(na[ep[ix]],12.,np.where(ma[ep[ix]],8.,2.)))/np.where(Y,1.,np.maximum(1,K[ep[ix]]))
    w=w/w.mean()
    scaler=svd=pair=None
    with threadpool_limits(limits=a.ml_threads):
        if cfg.startswith(('SGD','LOGIT')) or 'SVD' in cfg or 'CONTRAST' in cfg:
            scaler=StandardScaler().fit(X);X=np.clip(scaler.transform(X),-12,12)
        if 'SVD' in cfg:
            svd=TruncatedSVD(n_components=min(48,X.shape[1]-1),n_iter=5,random_state=seed).fit(X)
            X=svd.transform(X)
        if cfg.startswith('ET'):
            mod=ExtraTreesClassifier(n_estimators=120,max_depth=18,min_samples_leaf=8,max_features=.65,n_jobs=a.ml_threads,random_state=seed)
        elif cfg.startswith('HGB'):
            mod=HistGradientBoostingClassifier(max_iter=150,max_leaf_nodes=23,learning_rate=.06,min_samples_leaf=35,l2_regularization=8,early_stopping=False,random_state=seed)
        elif cfg.startswith('LOGIT'):
            mod=LogisticRegression(C=.3,max_iter=110,random_state=seed)
        else:
            mod=SGDClassifier(loss='log_loss',alpha=.001,max_iter=80,tol=1e-4,random_state=seed,average=True)
        guard(a);mod.fit(X,Y,sample_weight=w)
        if 'CONTRAST' in cfg:
            # Pairwise score: one positive/one competing negative from
            # the same known training group. All negatives remain in mod.
            e=ep[ix];pos=np.flatnonzero(Y);neg=np.flatnonzero(~Y);en=e[neg]
            match=np.searchsorted(en,e[pos]);ok=match<len(en);ok[ok]&=(en[match[ok]]==e[pos[ok]])
            dp=X[pos[ok]]-X[neg[match[ok]]]
            if len(dp)>=40:
                pair=SGDClassifier(loss='log_loss',alpha=.001,max_iter=80,tol=1e-4,random_state=seed+1,fit_intercept=False,average=True)
                pair.fit(np.vstack((dp,-dp)),np.r_[np.ones(len(dp)),np.zeros(len(dp))])
    guard(a);return dict(sel=sel,scaler=scaler,svd=svd,model=mod,pair=pair)
def rankpredict(a,D,obj,ix):
    p=np.empty(len(ix),float)
    with threadpool_limits(limits=a.ml_threads):
        for lo in range(0,len(ix),50000):
            guard(a);j=ix[lo:lo+50000];X=D['X'][np.ix_(j,obj['sel'])]
            if obj['scaler'] is not None:X=np.clip(obj['scaler'].transform(X),-12,12)
            if obj['svd'] is not None:X=obj['svd'].transform(X)
            z=o.proba(obj['model'],X,True)
            if obj['pair'] is not None:z=expit(logit(np.clip(z,1e-8,1-1e-8))+.35*np.clip(obj['pair'].decision_function(X),-8,8))
            p[lo:lo+len(j)]=z
    return p
def top_data(D,p,synthetic=False):
    if synthetic:
        ii=~D['y'];Q={**D,'X':D['X'][ii],'ep':D['ep'][ii],'y':D['y'][ii]};p=p[ii]
    else:Q=D
    top=b.top_table(Q,p);n=len(D['t']);top['agree3']=np.zeros(n,bool);top['base_agree']=np.zeros(n,bool)
    top['has']=np.bincount(Q['ep'],minlength=n)>0;top['vote_score']=top['score'].copy()
    if synthetic:need(not top['good'].any(),'synthetic true pair')
    return top
def coverage(D,top,phase,cfg):
    T=D['t'];kn=T.known.to_numpy(bool);hit=np.bincount(D['ep'],weights=D['y'],minlength=len(T))>0
    return dict(phase=phase,variant=cfg,groups=len(T),known=int(kn.sum()),shortlist_hits=int(hit.sum()),
                top_correct=int(top['good'].sum()),top_hard_correct=int((top['good']&top['hard']).sum()),
                shortlist_recall=float(hit.sum()/max(1,kn.sum())),top_recall=float(top['good'].sum()/max(1,kn.sum())))
def v8(a):
    # No dependency on V6 result selection. Must use the already authorized
    # numeric export with integrity / package provenance preserved.
    bundle=m.verify_export();configs=RANK[os.uname().nodename.split('.')[0]]
    st=read(a.parent/'status.json')
    need(st['status']=='V5D5_COMPLETE' and st['test_consumed'] is False and st['production_assignments']==0,'D5 prerequisite')
    f=common_fp(a,dict(bundle=sha(m.EXPORT/'bundle.json'),parent=sha(a.parent/'manifest.json'),configs=configs))
    d.bind(a.output/'manifest.json',f)
    G=pair_data(a,'GATE',bundle);T=G['t'];gateids=set(T.truth);rows=[];sels=[];cov=[];frozen={}
    for cfg in configs:
        status(a,'V5D8_RUNNING',stage='GATE_PAIR_OOF',active=cfg,done=len(frozen),planned=len(configs))
        path=a.private/(cfg+'_gate.joblib');r=b.load_file(path,f)
        if r is None:
            p=np.full(len(G['y']),-1.);seen=np.zeros(len(p),np.int8);folds=[]
            for fold,(tr,va) in enumerate(GroupKFold(5).split(T,groups=T.truth)):
                guard(a);need(set(T.truth.iloc[tr]).isdisjoint(T.truth.iloc[va]),'rank fold overlap')
                mk=np.zeros(len(T),bool);mk[va]=True;ix=np.flatnonzero(mk[G['ep']])
                pp=a.private/(cfg+f'_fold{fold}.joblib');z=b.load_file(pp,f)
                if z is None:
                    obj=rankfit(a,G,tr,cfg,617+fold);z=dict(ix=ix,p=rankpredict(a,G,obj,ix));b.checkpoint_file(pp,z,f);del obj;gc.collect()
                need(np.array_equal(z['ix'],ix),'pair fold order')
                p[ix]=z['p'];seen[ix]+=1;folds.append(dict(variant=cfg,fold=fold,groups_train=len(tr),groups_valid=len(va),pairs=len(ix)))
                log('V8_FOLD_DONE',cfg,fold,len(ix))
            need((seen==1).all() and np.isfinite(p).all(),'pair OOF completeness')
            top=top_data(G,p);ps=policy(a,T,top,top['score']);mm,_=s.eval_rows(T,top,top['score'],'GATE','PAIR_RERANK',cfg,ps)
            obj=rankfit(a,G,np.arange(len(T)),cfg,617)
            r=dict(model=obj,policies=ps,metrics=mm,coverage=coverage(G,top,'GATE',cfg),folds=folds)
            b.checkpoint_file(path,r,f);del p,top,obj;gc.collect()
        frozen[cfg]=r['policies'];rows.extend(r['metrics']);cov.append(r['coverage'])
        sels.extend(dict(track='PAIR_RERANK',variant=cfg,tier=k,policy=json.dumps(z,sort_keys=True)) for k,z in r['policies'].items())
        save_tables(a,metricas_gate=rows,seletores=sels,candidatos=cov)
    d.bind(a.output/'freeze_dev.json',dict(scope=SCOPE,policies=frozen));del G,T;gc.collect()
    H=pair_data(a,'CAL',bundle);T=H['t'];need(set(T.truth).isdisjoint(gateids),'CAL/GATE overlap')
    mets=[];pc=[];stress=[];strata=[]
    for i,cfg in enumerate(configs):
        status(a,'V5D8_RUNNING',stage='CAL_PAIR',active=cfg,done=len(configs),cal_completed=i)
        path=a.private/(cfg+'_cal.joblib');r=b.load_file(path,f)
        if r is None:
            r0=b.load_file(a.private/(cfg+'_gate.joblib'),f);p=rankpredict(a,H,r0['model'],np.arange(len(H['y'])))
            top=top_data(H,p);cf=top_data(H,p,True);ps=r0['policies']
            mm,pp=s.eval_rows(T,top,top['score'],'CAL','PAIR_RERANK',cfg,ps)
            ss=o.stress_rows(T,top,top['score'],cf,cf['score'],'PAIR_RERANK',cfg,{'LONG':ps})
            # Synthetic stress removes true pair AFTER scoring; context still
            # includes it. Diagnostic only, not new natural denominators.
            r=dict(metrics=mm,pcdt=pp,stress=ss,strata=stratify(T,top,top['score'],ps,'PAIR_RERANK',cfg),coverage=coverage(H,top,'CAL',cfg))
            b.checkpoint_file(path,r,f);del top,cf,p,r0;gc.collect()
        mets.extend(r['metrics']);pc.extend(r['pcdt']);stress.extend(r['stress']);strata.extend(r['strata']);cov.append(r['coverage'])
        save_tables(a,metricas=mets,pcdt=pc,desconhecidos_stress=stress,estratos=strata,candidatos=cov,
                    ranking=[r for r in mets if r['policy_selected']])
        log('V8_CAL_DONE',cfg,i+1,len(configs))
    status(a,'V5D8_COMPLETE',stage='COMPLETE',done=len(configs),cal_completed=len(configs),**summarize(a,mets))
def pack(a):
    names=('status.json','manifest.json','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv','ranking.tsv',
           'amostragem.tsv','desconhecidos_stress.tsv','estratos.tsv','candidatos.tsv','freeze_dev.json','resources.json')
    files=[a.output/n for n in names if (a.output/n).is_file()];need(files,'no aggregate')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p in files:
            need(not p.is_symlink(),'aggregate path');tar.add(p,arcname=p.name,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)
def selftest(a):
    n=1500;rng=np.random.default_rng(88);K=3;ep=np.repeat(np.arange(n),K)
    reason=np.repeat(['KNOWN','NATURAL','MASKED'],500);kn=reason=='KNOWN'
    T=pd.DataFrame(dict(eid=[str(i) for i in range(n)],truth=[str(i) for i in range(n)],known=kn,unknown_reason=reason,
      scenario='GATE_LONG',pcdts=[()]*n,ncand=K,cep_n=K,union_n=K,cep_target_n=1))
    y=(ep<500)&(np.tile(np.arange(K),n)==0)
    names=['gap_months','birth_gap','sex_match','cep_overlap_n','cep_present','base_present','last_meds_j','last_cids_j']
    X=rng.normal(size=(len(y),len(names))).astype(np.float32);X[:,0]=18;X[:,2]=1;X[:,1]=np.where(y,0,5);X[:,3]=y
    R,rn=relative(ep,X,n,names)
    D=dict(t=T,X=np.column_stack((X,R)),ep=ep,y=y,names=names+rn,raw_n=len(names))
    tr,va=next(GroupKFold(5).split(T,groups=T.truth))
    # check pair group sampler and ranks, using both lightweight and tree family.
    for cfg in ('SGD_CONTRAST','SGD_SVD','HGB_HARD','HGB_CONTRAST'):
        mod=rankfit(a,D,tr,cfg,88);p=rankpredict(a,D,mod,np.arange(len(y)));need(np.isfinite(p).all() and p[y].mean()>p[~y].mean(),'pair test '+cfg)
    q=np.clip(rng.random(n),0,1);top=dict(gap=np.full(n,18),pool=np.ones(n,bool),clinical=kn,dual=np.ones(n,bool))
    P={'A':q,'B':q*.8,'C':q*.6};mo=learn_combo(T,top,P,['A','B','C'])
    Z=predict_combo(T,top,P,mo);need(len(Z)>=10 and all(len(v)==n and np.isfinite(v).all() for v in Z.values()),'rank combo test')
    need(np.all(rank_score(np.array([-1.,.5]),np.array([0.,1.]))==[-1.,.5]),'cdf abstention test')
    log('SELFTEST_OK V5D7/V5D8 numeric cache, grouped sample, contrast, rank and conditional calibration')
def main():
    os.umask(0o077);p=argparse.ArgumentParser()
    p.add_argument('series',choices=('v7','v8','self-test','pack'));p.add_argument('--mode',choices=('legacy','shamam','fusion'),default='legacy')
    p.add_argument('--output',type=Path,required=True);p.add_argument('--parent',type=Path);p.add_argument('--v6',type=Path)
    p.add_argument('--peer',type=Path);p.add_argument('--archive',type=Path);p.add_argument('--budget-min',type=int,default=300)
    p.add_argument('--ml-threads',type=int,default=2);p.add_argument('--memory',default='8GB');p.add_argument('--max-rss-gib',type=int,default=18)
    p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-cache-gib',type=int,default=100)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.uf='SP'
    a.output=b.safe_dir(a.output);a.private=b.safe_dir(a.output/'private');a.cache=b.safe_dir(a.output/'cache')
    if a.series=='pack':need(a.archive is not None,'archive');pack(a);return
    if a.series=='self-test':a.fixture=True;selftest(a);return
    need(sha(s.__file__)==PIN6,'pinned V6 code');host=os.uname().nodename.split('.')[0]
    need(host in RANK and a.ml_threads<=(2 if host=='pipeta' else 8),'host guard')
    with contextlib.ExitStack() as st:
        d5.lock(st,a.output,True);d5.lock(st,a.parent,False)
        if a.series=='v7':
            d5.lock(st,a.v6,False)
            if a.mode=='fusion':d5.lock(st,a.peer,False)
        else:d5.lock(st,m.EXPORT,False)
        status(a,'V5D7_RUNNING' if a.series=='v7' else 'V5D8_RUNNING',stage='PREFLIGHT')
        atomic(a.output/'resources.json',h.resources())
        try:
            if a.series=='v7':v7(a)
            else:v8(a)
        except (b.Budget,KeyboardInterrupt) as e:status(a,('V5D7' if a.series=='v7' else 'V5D8')+'_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:status(a,('V5D7' if a.series=='v7' else 'V5D8')+'_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
