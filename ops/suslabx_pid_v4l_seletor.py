#!/usr/bin/env python3
"""V4L: SP AM RECENT, DEV only. Candidate-centric multi-view selection.
Reuse frozen G/H/J/K; no population inference, no reserve or PID persistence.
All distinct, hard-eligible top references per episode are used in training.
Candidate labels/identities are never numerical features. New learned selectors
do not use old supervised rejector probabilities as training predictors.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[_k]='1'
import argparse,contextlib,fcntl,gc,hashlib,itertools,json,resource,time
from pathlib import Path
from types import SimpleNamespace
import numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,RandomForestClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v4k_economica as k
j=k.j;h=k.h;g=k.g;f=k.f;e=k.e;b=k.b;need=k.need;sha=k.sha;log=k.log
K_PIN='0ce6ccbdf799df90159a10b760aca9892d8ac11686a7f6a46467e1a53dbf6026'
ZS=k.ZS
VIEWS=('SVD_ALL_HGB','SVD_ALL_ENS','SVD_ALL_ET','RAW_ALL_ET','SVD_ALL_RF','RAW_ALL_RF')
GATE=f.GATE;CAL=f.CAL
OLDG=('RF','HGB','OPEN','MIN')
# family, unknown weight, latent dimensions, population, open-set cascade
SPECS=[
 ('HGB_FAST',24,0,'ALL',False),('HGB_FAST',64,0,'ALL',False),
 ('HGB_FAST',128,0,'ALL',False),('HGB_FAST',24,0,'ALL',True),
 ('HGB_FAST',64,32,'ALL',False),('HGB_FAST',64,64,'ALL',True),
 ('HGB_WIDE',32,0,'ALL',False),('HGB_WIDE',96,0,'ALL',True),
 ('HGB_FAST',16,0,'ALL',False),('HGB_FAST',256,0,'ALL',False),
 ('RF_120',48,0,'ALL',False),('HGB_WIDE',64,64,'ALL',False),
 ('HGB_FAST',64,0,'EARLY',False),('HGB_FAST',64,0,'LATE',False),
 ('HGB_WIDE',64,0,'EARLY',True),('HGB_WIDE',64,0,'LATE',True),
 ('RF_180',96,0,'ALL',False),('HGB_WIDE',128,128,'ALL',False),
 ('HGB_FAST',48,32,'ALL',True),('HGB_WIDE',16,0,'ALL',False),
 ('RF_120',48,32,'ALL',False),('HGB_WIDE',256,0,'ALL',False),
 ('HGB_WIDE',48,0,'ALL',True),('RF_180',48,0,'ALL',True),
]
HEURS=('H_MAX_RF','H_MAX_HGB','H_MAX_OPEN','H_MAX_MIN','H_MEAN_MIN','H_MEAN_ALL','H_AGREE_MAX','H_VOTE')
def mid(s):
    fa,w,dim,role,op=s
    return f'{fa}_W{w}_D{dim}_{role}_'+('OPEN' if op else 'BIN')
def memory(a):
    x=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/2**20
    if x>a.max_rss_gib:
        log('RSS_SOFT_STOP',round(x,2),a.max_rss_gib)
        raise j.BudgetStop()
def budget(a):
    j.check(a);memory(a)
def cached(a,p):
    return g.cached(a,p)
def save(a,p,obj):
    g.save(a,p,obj)
def establish(a):
    a.gsha=sha(a.v4g/'manifest.json');hm=e.loadj(a.v4h/'manifest.json');hs=e.loadj(a.v4h/'status.json')
    hsha=sha(a.v4h/'manifest.json');jm=e.loadj(a.v4j/'manifest.json');js=e.loadj(a.v4j/'status.json')
    jsha=sha(a.v4j/'manifest.json');km=e.loadj(a.v4k/'manifest.json');ks=e.loadj(a.v4k/'status.json')
    ksha=sha(a.v4k/'manifest.json')
    need(e.loadj(a.v4g/'manifest.json')['code']==h.G_PIN,'G provenance')
    need(hm['code']==j.H_PIN and hm['v4g_manifest']==a.gsha and hm['v4g_status']==sha(a.v4g/'status.json'),'H provenance')
    need(jm['code']==k.J_PIN and jm['v4g']==a.gsha and jm['v4h']==hsha and jm['v4h_status']==sha(a.v4h/'status.json'),'J provenance')
    need(km['code']==K_PIN and km['v4g']==a.gsha and km['v4h']==hsha and km['v4j']==jsha and km['v4j_status']==sha(a.v4j/'status.json'),'K provenance')
    need(hs['status']=='V4H_COMPLETE' and js['status'] in ('V4J_COMPLETE','V4J_BUDGET_STOP') and ks['status']=='V4K_COMPLETE','parent state')
    need(all(x['production_assignments']==0 and not x.get('test_consumed',False) for x in (hs,js,ks)),'DEV only')
    a.hh=SimpleNamespace(output=a.v4h,msha=hsha);a.jj=SimpleNamespace(msha=jsha);a.kk=SimpleNamespace(msha=ksha)
    a.base=hs['winner'];need((a.v4h/'private'/'votes.json').is_file(),'missing parent votes')
    a.votes=h.votes(a.hh)
    return js,ks,dict(g=a.gsha,h=hsha,j=jsha,k=ksha,k_status=sha(a.v4k/'status.json'))
def replay(a,can,base,js,ks,rr):
    base,mm=k.baseline_j(a,can,base,js)
    for p in ks['winner']['policy_chain']:
        n=p['config'];sid=p['experiment'];ts=rr[n]
        if p['gate']=='NEW':
            # J and K score caches use distinct experiment names. Never fit.
            is_k='__K_' in sid;src=a.v4k if is_k else a.v4j;obj=cached(a.kk if is_k else a.jj,src/'private'/(sid+'.joblib'))
            need(obj is not None,'missing frozen score '+sid)
            for z in ZS:
                need(len(obj['scores'][z])==len(ts[z]),'score length')
                ts[z]['p_NEW']=obj['scores'][z]
        base=k.apply(can,base,ts,p)
    mm=k.metrics(can,base)
    need(mm==ks['winner']['metrics'] and k.allpass(mm),'K baseline replay mismatch')
    log('REPLAY_K_OK',len(ks['winner']['policy_chain']),mm['LATE_CAL']['correct'])
    return base,mm
def fit_schema(a):
    names={};union=[]
    for v in VIEWS:
        t,meta=h.source(a,a.v4g/'private'/f'score_{v}_{ZS[0]}.joblib')
        need(not set(meta)&{'eid','truth','ref','best_ref','known','top_correct','unknown_reason','y','scenario'},'label field')
        need(len(meta)==len(set(meta)),'duplicate meta')
        names[v]=list(meta)
        for c in meta:
            if c not in union:union.append(c)
        del t
    return names,union
def equal_ref(x,y):
    return j.same_ref(np.asarray(x,object),np.asarray(y,object))
def candidate_frame(a,z,can,rr,cross,schemas,union):
    p=a.p/f'candidates_{z}.joblib';old=cached(a,p)
    if old is not None:return old
    ts=[rr[v][z] for v in VIEWS];n=len(can[z]);nr=len(VIEWS)
    refs=[t.best_ref.to_numpy() for t in ts]
    hard=[f.mask_rule(t,h.policy(v,'NEW','ALL',0,0,0,0)) for v,t in zip(VIEWS,ts)]
    good=[t.top_correct.to_numpy(bool) for t in ts]
    # Fixed reference-free strata: HGB top-view temporal gap and pool size.
    strata=dict(gap=ts[0].top_gap_months.to_numpy(float),pool=ts[0].union_n.to_numpy(float))
    cand=[];xs=[];heurs=[]
    for i,v in enumerate(VIEWS):
        t=ts[i];r=refs[i];sel=hard[i].copy()
        for m in range(i):sel &= ~(hard[m]&equal_ref(r,refs[m]))
        ii=np.flatnonzero(sel)
        if not len(ii):continue
        equiv=np.column_stack([equal_ref(r[ii],s[ii]) for s in refs])
        elig=equiv&np.column_stack([s[ii] for s in hard])
        for m in range(nr):
            need(not np.any(equiv[:,m]&(good[m][ii]!=good[i][ii])),'inconsistent duplicate label')
        votes=equiv.sum(axis=1);support=elig.sum(axis=1)
        full,meta=h.source(a,a.v4g/'private'/f'score_{v}_{z}.joblib');need(list(meta)==schemas[v],'metadata changed')
        ix=j.align(full,can[z]);mat=np.full((len(ii),len(union)),np.nan,np.float32)
        mat[:,[union.index(c) for c in meta]]=full[meta].to_numpy(np.float32)[ix[ii]]
        del full
        # Cross-view context + focal tuple + agreement; no rejector scores in X.
        one=np.zeros((len(ii),nr),np.float32);one[:,i]=1
        score_mat=np.column_stack([u.score.to_numpy(float)[ii] for u in ts])
        margin_mat=np.column_stack([u.margin.to_numpy(float)[ii] for u in ts])
        # only evidence for supporting references (non-matching alternative
        # evidence still available in the cross context).
        pair=np.where(elig,score_mat,0.);margin=np.where(elig,margin_mat,0.)
        crossrep=equiv[:,[0,1,2,4]].any(axis=1)&equiv[:,[3,5]].any(axis=1)
        xx=np.column_stack([cross[ii],mat,one,equiv,elig,pair,margin,votes,support,crossrep])
        xs.append(xx.astype(np.float32,copy=False));del xx,mat
        # Fixed heuristic scores from prior models; NEVER used in new learner.
        gg=[]
        for gate in OLDG:
            vv=np.column_stack([np.nan_to_num(u['p_'+gate].to_numpy(float)[ii],nan=0.) for u in ts])
            vv=np.where(elig,vv,0.)
            gg.append((vv.max(axis=1),vv.sum(axis=1)/support))
        mx=np.column_stack([x[0] for x in gg]);av=np.column_stack([x[1] for x in gg])
        heur=np.column_stack([mx,av[:,3],av.mean(axis=1),mx[:,3]*(.75+.25*support/nr),support/nr])
        heurs.append(heur.astype(np.float32))
        # Representative hard-eligible candidate used for masks; all same-ref
        # votes from other views used as evidence. Never store these publicly.
        cc=pd.DataFrame(dict(ep=ii,view=i,ref=r[ii],good=good[i][ii],support=support,votes=votes,
             crossrep=crossrep,pair=t.score.to_numpy(float)[ii],pair_margin=t.margin.to_numpy(float)[ii],
             gap=t.top_gap_months.to_numpy(float)[ii],pool=t.union_n.to_numpy(float)[ii]))
        for rule in ('UNIQUE','DUAL','CLINICAL','STRONG','POOL8'):
            cc[rule]=f.mask_rule(t,h.policy(v,'NEW',rule,0,0,0,0))[ii]
        cand.append(cc)
    need(len(xs)>0,'no candidate rows '+z)
    c=pd.concat(cand,ignore_index=True);X=np.concatenate(xs);H=np.concatenate(heurs)
    need(len(c)==len(X)==len(H) and H.shape[1]==len(HEURS),'candidate features')
    need(not c.duplicated(['ep','ref']).any(),'candidate duplicates')
    # Freeze ordering by episode then view, for reproducible argmax.
    order=np.lexsort((c.view.to_numpy(),c.ep.to_numpy()))
    c=c.iloc[order].reset_index(drop=True);X=X[order];H=H[order]
    out=dict(c=c,X=X,H=H,strata=strata)
    save(a,p,out)
    log('CANDIDATES',z,'episodes',n,'unique_candidates',len(c),'features',X.shape[1])
    return out
def build_data(a,can,rr,cross):
    schemas,union=fit_schema(a)
    D={}
    for z in ZS:
        budget(a);D[z]=candidate_frame(a,z,can,rr,cross[z],schemas,union);gc.collect()
    need(len(set(v['X'].shape[1] for v in D.values()))==1,'feature shape')
    return D,union
def training_data(can,D):
    # One fold per truth group across all four GATE scenarios, not per candidate.
    info=pd.concat([can[z].assign(scenario=z) for z in GATE],ignore_index=True)
    cal_truth=set(pd.concat([can[z].truth for z in CAL],ignore_index=True))
    need(not set(info.truth)&cal_truth,'GATE/CAL patient groups overlap')
    eps=[];rows={};offset=0;ro=0
    for z in GATE:
        c=D[z]['c'];ix=c.ep.to_numpy(np.int64)+offset;eps.append(ix)
        rows[z]=slice(ro,ro+len(c));ro+=len(c);offset+=len(can[z])
    ep=np.concatenate(eps);cg=info.truth.to_numpy()[ep];role=info.scenario.to_numpy()[ep]
    kn=info.known.to_numpy(bool)[ep];why=info.unknown_reason.to_numpy()[ep];y=np.concatenate([D[z]['c'].good.to_numpy(np.int8) for z in GATE])
    need(not np.any((y==1)&~kn),'unknown positive')
    # Balance episode contributions, rather than rewarding fragmentation.
    count=np.bincount(ep,minlength=len(info));weights=1./count[ep]
    folds=np.full(len(info),-1,np.int8)
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(info,groups=info.truth)):
        need(not set(info.truth.iloc[tr])&set(info.truth.iloc[va]),'group leakage')
        folds[va]=i
    need((folds>=0).all(),'fold coverage')
    return dict(ep=ep,group=cg,role=role,kn=kn,why=why,y=y,w=weights,fold=folds[ep],rows=rows)
def factory(a,fam,seed):
    if fam.startswith('HGB'):
        wide=fam=='HGB_WIDE'
        return HistGradientBoostingClassifier(max_iter=260 if wide else 160,learning_rate=.055 if wide else .075,
             max_leaf_nodes=63 if wide else 31,min_samples_leaf=50 if wide else 45,
             l2_regularization=8 if wide else 5,early_stopping=False,random_state=seed)
    nt=int(fam.split('_')[1])
    return RandomForestClassifier(n_estimators=nt,max_depth=20,min_samples_leaf=15,max_features=.38,
            n_jobs=a.ml_threads,random_state=seed)
def train(a,X,y,kn,why,w,spec,seed):
    fam,uw,dim,role,op=spec
    need(np.unique(y).size==2 and np.unique(kn).size==2,'classes')
    with threadpool_limits(limits=a.ml_threads):
        tr=h.fit_transform(X,dim) if dim else None
        xx=h.transform(X,tr) if tr is not None else h.numeric(X)[0]
        weight=w*np.where(kn,1.,np.where(why=='NATURAL',float(uw),float(uw)/2))
        m=factory(a,fam,seed)
        if op:
            m.fit(xx,kn.astype(np.int8),sample_weight=weight)
            m2=factory(a,fam,seed+1).fit(xx[kn],y[kn],sample_weight=w[kn])
        else:m.fit(xx,y,sample_weight=weight);m2=None
    return dict(transform=tr,first=m,second=m2)
def train_experiment(a,spec,D,td,X):
    sid=mid(spec);p=a.p/(sid+'_scores.joblib');old=cached(a,p)
    if old is not None:return old
    fam,uw,dim,role,op=spec
    keep=np.ones(len(X),bool)
    if role=='EARLY':keep=td['role']!='LATE_TRAIN'
    elif role=='LATE':keep=td['role']=='LATE_TRAIN'
    pred=np.full(len(X),np.nan,np.float32)
    for i in range(5):
        tr=np.flatnonzero((td['fold']!=i)&keep);va=np.flatnonzero(td['fold']==i)
        p0=a.p/(sid+f'_fold{i}.joblib');v=cached(a,p0)
        if v is None:
            budget(a);start=time.monotonic()
            obj=train(a,X[tr],td['y'][tr],td['kn'][tr],td['why'][tr],td['w'][tr],spec,50261+i)
            v=dict(va=va,p=j.predict(a,X[va],obj).astype(np.float32),seconds=time.monotonic()-start)
            save(a,p0,v);del obj;gc.collect()
        need(np.array_equal(va,v['va']) and np.isfinite(v['p']).all(),'fold score')
        pred[va]=v['p'];log('FOLD_L',sid,i,len(tr),len(va),round(v['seconds'],1))
    need(np.isfinite(pred).all(),'missing fold scores')
    mp=a.p/(sid+'_model.joblib');obj=cached(a,mp)
    if obj is None:
        budget(a);ix=np.flatnonzero(keep)
        obj=dict(spec=spec,model=train(a,X[ix],td['y'][ix],td['kn'][ix],td['why'][ix],td['w'][ix],spec,50261))
        save(a,mp,obj)
    need(tuple(obj['spec'])==tuple(spec),'model spec')
    out={z:pred[td['rows'][z]] for z in GATE}
    for z in CAL:out[z]=j.predict(a,D[z]['X'],obj['model']).astype(np.float32)
    need(all(np.isfinite(x).all() for x in out.values()),'nonfinite scores')
    save(a,p,dict(scores=out,model_sha=sha(mp),features=X.shape[1]+dim))
    del obj;gc.collect()
    return cached(a,p)
def select(can,D,scores):
    out={}
    for z in ZS:
        c=D[z]['c'];n=len(can[z]);ep=c.ep.to_numpy(np.int64);p=np.asarray(scores[z],float)
        need(len(p)==len(c) and np.isfinite(p).all(),'candidate score length')
        order=np.lexsort((c.view.to_numpy(),-p,ep));ee=ep[order]
        first=np.r_[True,ee[1:]!=ee[:-1]];lead=order[first];ids=ep[lead]
        # Second distinct candidate only, not another view of same ref.
        sec=np.zeros(n,float);nextix=np.flatnonzero(first)+1;nextix=nextix[nextix<len(order)]
        nextix=nextix[ee[nextix]==ee[nextix-1]];sec[ee[nextix]]=p[order[nextix]]
        t=can[z].copy();t['best_ref']=None;t['top_correct']=False
        t.loc[ids,'best_ref']=c.ref.to_numpy()[lead];t.loc[ids,'top_correct']=c.good.to_numpy(bool)[lead]
        t['p_SEL']=0.;t.loc[ids,'p_SEL']=p[lead];t['sel_margin']=t.p_SEL.to_numpy()-sec
        t['eligible']=False;t.loc[ids,'eligible']=True
        for key in ('support','votes','pair','pair_margin','gap','pool','crossrep','UNIQUE','DUAL','CLINICAL','STRONG','POOL8'):
            x=np.zeros(n,dtype=c[key].to_numpy().dtype);x[ids]=c[key].to_numpy()[lead];t[key]=x
        out[z]=t
    return out
RULES=('ALL','SUP2','SUP3','SUP4','SUP5','SUP6','CROSS','UNIQUE','DUAL','CLINICAL','STRONG','POOL8',
       'GAP2','POOL4','GAP3POOL8','SUP3_GAP2','SUP3_CROSS','SUP3_UNIQUE','SUP4_POOL8','UNIQUE_GAP2')
def rule(t,r):
    q=t.eligible.to_numpy(bool)&(t.sel_margin.to_numpy()>1e-9)
    if r=='ALL':return q
    if r in ('UNIQUE','DUAL','CLINICAL','STRONG','POOL8'):return q&t[r].to_numpy(bool)
    if r=='CROSS':return q&t.crossrep.to_numpy(bool)
    if r=='GAP2':return q&(t.gap.to_numpy()<=2)
    if r=='POOL4':return q&(t.pool.to_numpy()<=4)
    if r=='GAP3POOL8':return q&(t.gap.to_numpy()<=3)&(t.pool.to_numpy()<=8)
    if r=='UNIQUE_GAP2':return rule(t,'UNIQUE')&rule(t,'GAP2')
    if r.startswith('SUP'):
        main,*rest=r.split('_');x=q&(t.support.to_numpy()>=int(main[3:]))
        return x&rule(t,rest[0]) if rest else x
    raise ValueError(r)
def mask(t,p):
    return rule(t,p['rule'])&(t.p_SEL.to_numpy()>=p['cut'])&(t.sel_margin.to_numpy()>=p['margin'])&(t.pair.to_numpy()>=p['pair'])
def apply(base,ts,p):
    return {z:k.extend(base[z],ts[z],mask(ts[z],p)) for z in ZS}
def empty_base(ts):
    return {z:(np.zeros(len(t),bool),np.full(len(t),None,object),np.zeros(len(t),bool),np.zeros(len(t),bool)) for z,t in ts.items()}
def search(ts,base,bm,sid):
    cs={z:h.Counter(t) for z,t in ts.items()};ds={z:j.delta(cs[z],base[z],t.best_ref.to_numpy()) for z,t in ts.items()}
    pref={z:k.RiskPrefix(cs[z],t.p_SEL,rule(t,'ALL'),ds[z][0],ds[z][1]) for z,t in ts.items()}
    solo={z:k.RiskPrefix(cs[z],t.p_SEL,rule(t,'ALL'),cs[z].cat,np.zeros(5,np.int64)) for z,t in ts.items()}
    chosen={};total=passes=0
    for r in RULES:
        seed={z:rule(t,r) for z,t in ts.items()}
        for margin,pair in itertools.product((0.,.01,.05,.10,.20,.40,.70),(.5,.8,.95)):
            m={z:seed[z]&(t.sel_margin.to_numpy()>=margin)&(t.pair.to_numpy()>=pair) for z,t in ts.items()}
            grids={z:pref[z].grid(m[z]) for z in ZS};single={z:solo[z].grid(m[z]) for z in ZS}
            for mode,gg,zs in [('JOINT',grids,ZS),('GATE_FIRST',grids,GATE),('SINGLE',single,ZS)]:
                target='LATE_TRAIN' if mode=='GATE_FIRST' else 'LATE_CAL'
                pass0=np.logical_and.reduce([gg[z][0]&(gg[z][5]==0) for z in zs])
                if mode!='SINGLE':
                    pass0 &= np.logical_and.reduce([gg[z][2]>=bm[z]['correct'] for z in zs])
                    pass0 &= gg[target][2]>bm[target]['correct']
                ii=np.flatnonzero(pass0)
                total+=len(k.CUT)
                if mode=='JOINT':passes+=len(ii)
                if not len(ii):continue
                val=gg[target][2];gain=sum(gg[z][2] for z in zs);err=sum(gg[z][3] for z in zs)
                quality=np.minimum.reduce([gg[z][1] for z in zs])
                ix=ii[np.lexsort((quality[ii],-err[ii],gain[ii],val[ii]))[-1]]
                key=(int(val[ix]),int(gain[ix]),-int(err[ix]),float(quality[ix]))
                if mode not in chosen or key>chosen[mode][0]:
                    chosen[mode]=(key,dict(experiment=sid,rule=r,cut=float(k.CUT[ix]),pair=pair,margin=margin))
    output={}
    for mode,(key,p) in chosen.items():
        bb=empty_base(ts) if mode=='SINGLE' else base
        new=apply(bb,ts,p);mm=k.metrics(ts,new)
        target='LATE_TRAIN' if mode=='GATE_FIRST' else 'LATE_CAL'
        need(mm[target]['correct']==key[0],'grid versus exact')
        if mode=='JOINT':need(k.allpass(mm) and all(mm[z]['correct']>=bm[z]['correct'] for z in ZS),'joint exact fail')
        if mode=='SINGLE':need(k.allpass(mm),'single exact fail')
        if mode=='GATE_FIRST':need(k.allpass({z:mm[z] for z in GATE}),'gate exact fail')
        output[mode]=dict(policy=p,metrics=mm,pass_all=k.allpass(mm))
    return dict(chosen=output,thresholds=total,passes=passes)
def ensemble(scores,ids,how):
    if how=='MEAN':return {z:np.mean([scores[x][z] for x in ids],axis=0) for z in ZS}
    if how=='MIN':return {z:np.minimum.reduce([scores[x][z] for x in ids]) for z in ZS}
    if how=='MAX':return {z:np.maximum.reduce([scores[x][z] for x in ids]) for z in ZS}
    raise ValueError(how)
def stress(can,D,base,label):
    rows=[]
    for z in ZS:
        t=can[z];m,ref,ok,conf=base[z];kn=t.known.to_numpy(bool);why=t.unknown_reason.to_numpy()
        gap=D[z]['strata']['gap'];pool=D[z]['strata']['pool']
        gg=[('ALL',np.ones(len(t),bool)),('GAP0_1',gap<=1),('GAP2_3',(gap>=2)&(gap<=3)),
            ('GAP4_6',(gap>=4)&(gap<=6)),('GAP_OTHER',~(gap<=6))]
        pp=[('ALL',np.ones(len(t),bool)),('POOL1',pool==1),('POOL2_4',(pool>=2)&(pool<=4)),
            ('POOL5_16',(pool>=5)&(pool<=16)),('POOL17_64',(pool>=17)&(pool<=64)),('POOL_OTHER',~((pool>=1)&(pool<=64)))]
        for (gl,gm),(pl,pm) in itertools.product(gg,pp):
            ix=gm&pm;n=int(ix.sum())
            if not n:continue
            acc=int((ix&m).sum());cor=int((ix&m&ok).sum());nu=int((ix&~kn).sum());wu=int((ix&m&~kn).sum())
            rows.append(dict(model=label,scenario=z,gap=gl,pool=pl,episodes=n,known=int((ix&kn).sum()),unknown=nu,
                accepted=acc,correct=cor,wrong=acc-cor,unknown_wrong=wu,
                natural_unknown=int((ix&~kn&(why=='NATURAL')).sum()),masked_unknown=int((ix&~kn&(why=='MASKED')).sum()),
                precision=cor/acc if acc else '',precision_ci95_lower=b.wilson(cor,acc)[0],
                unknown_ci95_upper=b.wilson(wu,nu)[1],release_qualified=False))
    return rows
def unknown_union(can,base,label):
    rows=[]
    for why in ('ALL','NATURAL','MASKED'):
        allg=set();bad=set();occ=0
        for z in ZS:
            t=can[z];q=~t.known.to_numpy(bool)
            if why!='ALL':q &= t.unknown_reason.to_numpy()==why
            allg.update(t.truth.to_numpy()[q]);bad.update(t.truth.to_numpy()[q&base[z][0]]);occ+=int(q.sum())
        rows.append(dict(model=label,unknown_reason=why,scenario_occurrences=occ,unique_groups=len(allg),groups_any_wrong=len(bad),
            diagnostic_ci95_upper=b.wilson(len(bad),len(allg))[1],independent_test=False))
    return rows
def report(a,phase,results,chain,bm,mm,planned,can,D,base0,base):
    inc=mm['LATE_CAL']['correct']-bm['LATE_CAL']['correct'];dt=time.monotonic()-a.start
    rs=[]
    for r in results:
        ch=r['chosen'];gf=ch.get('GATE_FIRST',{});ss=ch.get('SINGLE',{})
        rs.append(dict(experiment=r['experiment'],source=r['source'],seconds=r['seconds'],thresholds=r['thresholds'],
            qualified_improvements=r['passes'],added_late=r['added_late'],late_correct=r['late_correct'],
            late_errors=r['late_errors'],all_errors=r['all_errors'],
            gate_first_pass_all=gf.get('pass_all',False),gate_first_late_correct=gf.get('metrics',{}).get('LATE_CAL',{}).get('correct',''),
            gate_first_late_unknown=gf.get('metrics',{}).get('LATE_CAL',{}).get('shift',{}).get('unknown_wrong',''),
            standalone_late_correct=ss.get('metrics',{}).get('LATE_CAL',{}).get('correct',''),
            policy_json=json.dumps(ch.get('JOINT',{}).get('policy'),sort_keys=True),
            gate_first_json=json.dumps(gf,sort_keys=True),standalone_json=json.dumps(ss,sort_keys=True)))
    b.save_tsv(a.output/'experimentos.tsv',rs)
    b.save_tsv(a.output/'prevalencias.tsv',k.diag(bm,'V4K')+k.diag(mm,'V4L'))
    b.save_tsv(a.output/'estratos.tsv',stress(can,D,base0,'V4K')+stress(can,D,base,'V4L'))
    b.save_tsv(a.output/'desconhecidos.tsv',unknown_union(can,base0,'V4K')+unknown_union(can,base,'V4L'))
    b.save_tsv(a.output/'candidatos.tsv',[dict(scenario=z,episodes=len(can[z]),known=int(can[z].known.sum()),
         unique_candidate_rows=len(D[z]['c']),episodes_with_candidate=D[z]['c'].ep.nunique(),
         correct_candidate_rows=int(D[z]['c'].good.sum()),features=D[z]['X'].shape[1]) for z in ZS])
    e.atomic(a.output/'status.json',dict(status=phase,scope='SP AM RECENT DEV',experiments_complete=len(results),experiments_planned=planned,
        elapsed_minutes=round(dt/60,2),peak_rss_gib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/2**20,3),
        production_assignments=0,test_consumed=False,independent_test_required=True,
        winner=dict(type='V4K_PLUS_V4L',pass_dev=k.allpass(mm),metrics=mm,policy_chain=chain),
        v4k_baseline=bm,late_increment=inc,late_relative_gain=mm['LATE_CAL']['correct']/max(1,bm['LATE_CAL']['correct'])-1,
        thresholds=sum(r['thresholds'] for r in results),
        warning='Reused DEV only. Gate-first audit selects on OOF GATE and inspects CAL; baseline previously selected on CAL. No independent validation; zero observed errors is not zero population risk. Strata and pooled unknown diagnostics are not release decisions.'))
    log('STATUS',phase,len(results),'/',planned,'LATE_CAL',mm['LATE_CAL']['correct'],'gain',inc,'minutes',round(dt/60,1))
def selftest():
    rng=np.random.default_rng(515);n=4000;kn=np.arange(n)<2800
    can={z:pd.DataFrame(dict(eid=[f'e{i}' for i in range(n)],truth=[f'{z}t{i}' for i in range(n)],known=kn,
        unknown_reason=np.where(kn,'KNOWN','NATURAL'))) for z in ZS}
    D={};scores={}
    for z in ZS:
        ep=np.repeat(np.arange(n),2);v=np.tile([0,1],n);y=kn[ep]&(v==0)
        c=pd.DataFrame(dict(ep=ep,view=v,ref=[f'r{i}_{v0}' for i,v0 in zip(ep,v)],good=y,support=3,votes=4,
            pair=.99,pair_margin=.8,gap=1,pool=3,crossrep=True,UNIQUE=True,DUAL=True,CLINICAL=True,STRONG=True,POOL8=True))
        X=rng.normal(size=(len(c),25)).astype(np.float32);X[:,0]+=y*4
        D[z]=dict(c=c,X=X,strata=dict(gap=np.ones(n),pool=np.full(n,3)))
        scores[z]=np.where(y,.9999,.1)
    td=training_data(can,D);need(len(td['fold'])==sum(len(D[z]['c']) for z in GATE),'training rows')
    ts=select(can,D,scores);need(all(t.top_correct.sum()==2800 for t in ts.values()),'candidate selection')
    base=empty_base(ts)
    for z in ZS:
        m=np.arange(n)<800;base[z]=(m,ts[z].best_ref.to_numpy(),ts[z].top_correct.to_numpy(bool),np.zeros(n,bool))
    bm=k.metrics(can,base);r=search(ts,base,bm,'SYNTH');ch=r['chosen']['JOINT']
    need(ch['metrics']['LATE_CAL']['correct']==2800 and ch['pass_all'],'exact search')
    # Force duplicate-score ties; must not link ambiguous distinct candidates.
    tie={z:np.full(len(D[z]['c']),.999) for z in ZS}
    need(not rule(select(can,D,tie)[ZS[0]],'ALL').any(),'tie abstention')
    a=SimpleNamespace(ml_threads=2);z=ZS[0];X=D[z]['X'];c=D[z]['c'];ep=c.ep.to_numpy()
    obj=train(a,X,c.good.to_numpy(np.int8),kn[ep],can[z].unknown_reason.to_numpy()[ep],np.full(len(c),.5),
        ('HGB_FAST',24,8,'ALL',True),42)
    need(np.isfinite(j.predict(a,X,obj)).all(),'SVD cascade')
    log('SELFTEST_OK V4L: grouped fold, candidate argmax/tie, exact gate-first/union/single, HGB+SVD')
def main():
    root=Path('/dados/abertos/suslabx/state/identity');ap=argparse.ArgumentParser(description=__doc__)
    for v,dt in [('g','20261222'),('h','20261223'),('j','20261223'),('k','20261223')]:
        ap.add_argument('--v4'+v,type=Path,default=root/f'pid_v4{v}_{dt}')
    ap.add_argument('--output',type=Path,default=root/'pid_v4l_20261223')
    ap.add_argument('--budget-min',type=int,default=470);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--max-rss-gib',type=float,default=24);ap.add_argument('--self-test',action='store_true');a=ap.parse_args()
    os.umask(0o077);f.verify()
    need(sha(f.__file__)==h.F_PIN and sha(g.__file__)==h.G_PIN and sha(h.__file__)==j.H_PIN and sha(j.__file__)==k.J_PIN and sha(k.__file__)==K_PIN,'code pin')
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:selftest();return
    parents=[a.v4g,a.v4h,a.v4j,a.v4k]
    need(1<=a.ml_threads<=10 and a.budget_min>=15 and all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in parents),'arguments')
    a.start=time.monotonic();a.output.mkdir(parents=True,mode=0o700,exist_ok=True);a.p=a.output/'private';a.p.mkdir(mode=0o700,exist_ok=True)
    os.chmod(a.output,0o700);os.chmod(a.p,0o700)
    with contextlib.ExitStack() as lock:
        for src in parents+[a.output]:
            fd=lock.enter_context((src/'.lock').open('a' if src==a.output else 'rb'))
            fcntl.flock(fd,(fcntl.LOCK_EX if src==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        js,ks,pins=establish(a)
        # Deterministic queue. RF after fast experiments; fixed ensemble
        # memberships do not depend on evaluation metrics.
        jobs=[(x,'HEUR',x) for x in HEURS]
        for i,s in enumerate(SPECS):
            jobs.append((mid(s),'FIT',s))
            if i in (3,7,11,15,19,23):
                ids=[mid(x) for x in SPECS[max(0,i-3):i+1]]
                for how in ('MEAN','MIN','MAX'):jobs.append((f'ENS_{i}_{how}','ENS',(ids,how)))
        jobs += [('REVISIT_'+x,'REUSE',x) for x in HEURS]
        jobs += [('REVISIT_'+mid(x),'REUSE',mid(x)) for x in SPECS[:12]]
        fp=dict(code=sha(__file__),parents=pins,jobs=json.loads(json.dumps(jobs)),views=list(VIEWS),ml_threads=a.ml_threads,
            numpy=np.__version__,pandas=pd.__version__,sklearn=__import__('sklearn').__version__)
        mf=a.output/'manifest.json'
        if mf.exists():need(e.loadj(mf)==fp,'manifest mismatch')
        else:e.atomic(mf,fp)
        a.msha=sha(mf)
        can,base,cross,labels,refs=j.prepare(a)
        rr={n:k.aligned(j.get_compact(a,n),can) for n in VIEWS}
        base0,bm=replay(a,can,base,js,ks,rr);base=base0;mm=bm
        D,union=build_data(a,can,rr,cross)
        feature_names=labels+['FOCAL::'+c for c in union]+[prefix+'::'+v for prefix in ('VIEW','MATCH','HARD_MATCH','PAIR','PAIR_MARGIN') for v in VIEWS]+['VOTES','HARD_SUPPORT','CROSS_REP']
        need(len(feature_names)==D[ZS[0]]['X'].shape[1] and len(feature_names)==len(set(feature_names)),'feature manifest')
        b.save_tsv(a.output/'atributos.tsv',[dict(index=i,name=c) for i,c in enumerate(feature_names)])
        del rr,cross,refs;gc.collect()
        td=training_data(can,D);X=np.concatenate([D[z]['X'] for z in GATE]);memory(a)
        log('TRAINING_L','rows',len(X),'features',X.shape[1],'unique_groups',len(set(td['group'])))
        result=[];chain=[];scores={};stopped=False
        report(a,'V4L_PREPARED',result,chain,bm,mm,len(jobs),can,D,base0,base)
        for sid,kind,obj in jobs:
            p=a.p/(sid+'_decision.json');start=time.monotonic()
            try:
                if not p.exists():budget(a)
                if kind=='HEUR':score={z:D[z]['H'][:,HEURS.index(obj)] for z in ZS}
                elif kind=='FIT':score=train_experiment(a,obj,D,td,X)['scores']
                elif kind=='ENS':score=ensemble(scores,*obj)
                elif kind=='REUSE':score=scores[obj]
                else:raise ValueError(kind)
                scores[sid]=score
                ts=select(can,D,score)
                sig=hashlib.sha256(json.dumps(chain,sort_keys=True).encode()).hexdigest()
                if p.exists():
                    r=e.loadj(p);need(r['manifest']==a.msha and r['parent_chain']==sig,'decision checkpoint')
                else:
                    r=dict(manifest=a.msha,parent_chain=sig,experiment=sid,source=kind,**search(ts,base,mm,sid),
                        seconds=round(time.monotonic()-start,2))
                prev=mm['LATE_CAL']['correct'];ch=r['chosen'].get('JOINT')
                if ch:
                    new=apply(base,ts,ch['policy']);q=k.metrics(can,new)
                    need(q==ch['metrics'] and k.allpass(q) and all(q[z]['correct']>=mm[z]['correct'] for z in ZS) and q['LATE_CAL']['correct']>prev,'decision replay mismatch')
                    chain.append(ch['policy']);base=new;mm=q
                r.update(late_correct=mm['LATE_CAL']['correct'],added_late=mm['LATE_CAL']['correct']-prev,
                    late_errors=mm['LATE_CAL']['accepted']-mm['LATE_CAL']['correct'],all_errors=sum(m['accepted']-m['correct'] for m in mm.values()))
                e.atomic(p,r);result.append(r);del ts;gc.collect()
                report(a,'V4L_RUNNING',result,chain,bm,mm,len(jobs),can,D,base0,base)
            except j.BudgetStop:
                stopped=True;log('BUDGET_STOP',sid);break
        report(a,'V4L_BUDGET_STOP' if stopped else 'V4L_COMPLETE',result,chain,bm,mm,len(jobs),can,D,base0,base)
if __name__=='__main__':main()
