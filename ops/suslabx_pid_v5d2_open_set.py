#!/usr/bin/env python3
"""V5D.2 GO: cached DEV rankers, expanded temporal cohorts, open-set rejection.
One person per denominator; artificial shortlist removal is diagnostic only.
No source data, held identities, independent TEST, or PID persistence.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='1'
import argparse,contextlib,gc,json,math,shutil,tarfile,time
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d1_retomada as h
d=h.d;b=h.b;t=h.t;v=h.v;d5=d.d5
need=h.need;sha=h.sha;read=h.read;atomic=h.atomic;log=h.log
identity=d.identity
P=Path('/var/tmp/erlen_v5d2_pipeta_ferre')
OLD=d.PIPE
BOLD=d5.WORK
D1=h.POUT/'GO'
PIN_H='bd4177750c47869a0f0a493ef226bfafa980ce6a95d407c8caa4d014517d950f'
TIERS=('GOLD','SCREEN','PRATA99','PRATA98')
TRACKS=('LEGACY_HGB','LEGACY_ENS','SHAMAM_HGB','SHAMAM_ENS')
VARIANTS=('DIRECT','VOTE3','HGB_BINARY','HGB_OPEN','HGB_FACTOR','ET_OPEN')
RULES=('ALL','clinical','dual','pool','agree3','base_agree')
SCENARIOS=('RECENT','GAP','LONG','XLONG')
def update(a,state,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=state,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
      stage_budget_min=a.budget_min,uf='GO',scope='V5D2_EXPOSED_DEV_ONLY',production_assignments=0,
      independent_test_required=True,test_consumed=False,**a.progress))
def guard(a):h.guard(a)
def scenario_name(role,z):return role+{'RECENT':'','GAP':'_GAP','LONG':'_LONG','XLONG':'_XLONG'}[z]
def views(T,role):
    out={}
    for z in SCENARIOS:
        ix=np.flatnonzero(T.scenario.eq(scenario_name(role,z)))
        if len(ix):
            need(T.truth.iloc[ix].is_unique,'scenario has duplicate people')
            out[z]=ix
    # One label-independent observation/person, prefer longest available window.
    allix=np.concatenate([out[z] for z in reversed(SCENARIOS) if z in out])
    rep=allix[~T.truth.iloc[allix].duplicated().to_numpy()]
    out['LONGEST']=rep
    # Intentional enrichment: distinct people ever naturally absent, then
    # masked, then known. Audit only, not a prevalence or homologation estimate.
    cat=np.where(T.unknown_reason.eq('NATURAL'),0,np.where(T.unknown_reason.eq('MASKED'),1,2))
    ii=allix[np.argsort(cat[allix],kind='stable')]
    out['OPEN_ENRICHED']=ii[~T.truth.iloc[ii].duplicated().to_numpy()]
    return out
def select_top(D,p,legacy):
    n=len(D['t']);ep=D['ep'];p=np.asarray(p)
    ix=np.flatnonzero(p>=0);o=ix[np.lexsort((ix,-p[ix],ep[ix]))];es=ep[o]
    lead=np.full(n,-1,int)
    if len(es):
        first=np.r_[True,es[1:]!=es[:-1]];lead[es[first]]=o[first]
    return lead
def compact(D,scores,track,stress=False):
    legacy=track.startswith('LEGACY')
    orig=D
    if legacy and stress:
        mask=~D['y'].astype(bool)
        D={**D,'X':D['X'][mask],'ep':D['ep'][mask],'y':D['y'][mask]}
        scores={k:x[mask] for k,x in scores.items()}
    elif stress:
        scores={k:np.where(orig['y'],-1.,x) for k,x in scores.items()}
    core=('HGB','RF','ET')
    avg=np.mean([scores[k] for k in core],axis=0)
    p=scores['HGB'] if track.endswith('_HGB') else avg
    lead=select_top(D,p,legacy);has=lead>=0
    rows=np.flatnonzero(has)
    if legacy:top=b.top_table(D,p)
    else:top=h.top_data(D,p,'SHAMAM_HGB' if track.endswith('_HGB') else 'SHAMAM_ENS')
    leaders={k:select_top(D,x,legacy) for k,x in scores.items()}
    n=len(lead);votes=sum((leaders[k]==lead)&has for k in core)
    top['agree3']=has&(votes==3)
    other='BASE' if 'BASE' in scores else 'LAT'
    top['base_agree']=has&(leaders[other]==lead) if other in leaders else np.zeros(n,bool)
    # All confidence context is evaluated at the selected candidate; never
    # use true ref, known status, or the reason of missingness as a predictor.
    desc=[votes,top['base_agree'],has]
    selected_scores=[]
    for k,x in scores.items():
        a0=np.full(n,-1.,np.float32);a0[rows]=x[lead[rows]]
        a1=np.full(n,-1.,np.float32);ok=leaders[k]>=0;a1[ok]=x[leaders[k][ok]]
        desc.extend([a0,a1,a1-a0,(leaders[k]==lead)&has])
        if k in core:selected_scores.append(a0)
    top['vote_score']=np.min(selected_scores,axis=0)
    top['X']=np.column_stack([top['X'],*desc]).astype(np.float32)
    top['has']=has
    need(np.isfinite(top['X']).all(),'gate features finite')
    if stress:need(not top['good'].any(),'truth still in masked shortlist')
    return top
def subset(top,ix):return {k:x[ix] for k,x in top.items()}
def legacy_input(a,freeze,fp,folder,role):
    a.fit_groups=a.gate_groups=a.cal_groups=10**9
    D=b.dev_load(a,'GO',freeze,role)
    tr=b.load_file(folder/'transform.joblib',fp);need(tr is not None,'missing V5B transform')
    scores={}
    for k,exp in [('HGB','HGB_RAW'),('RF','RF_RAW'),('ET','ET_RAW'),('LAT','HGB_LAT32')]:
        guard(a);obj=b.load_file(folder/(exp+'_rank.joblib'),fp)
        if k=='LAT' and obj is None:continue
        need(obj is not None,'missing frozen V5B ranker '+exp)
        if hasattr(obj,'n_jobs'):obj.n_jobs=a.ml_threads
        p=np.empty(len(D['y']),np.float32);rr=exp.split('_',1)[1]
        for i in range(0,len(p),50000):
            guard(a);ii=slice(i,i+50000);X=b.rep(D['X'][ii],rr,tr,D['raw_n'])
            with threadpool_limits(limits=a.ml_threads):p[ii]=obj.predict_proba(X)[:,1]
            del X
        scores[k]=p;del obj;gc.collect();log('RANK_REUSE',role,exp,len(p))
    return D,scores
def shamam_input(a,load,role):
    D=load(role+'_LONG');need(D['t'].truth.is_unique,'SHAMAM target duplicates')
    scores={}
    for k,ex in [('HGB','SHAMAM_HGB'),('RF','SHAMAM_RF'),('ET','SHAMAM_ET'),('BASE','BASE_HGB')]:
        guard(a);obj=load(ex+'_model')
        if hasattr(obj[1],'n_jobs'):obj[1].n_jobs=a.ml_threads
        scores[k]=d.predict_rank(a,D,ex,obj);del obj;gc.collect();log('SHAMAM_REUSE',role,ex,len(scores[k]))
    return D,scores
def make_compacts(a,fp,freeze,bfp,folder,load,role):
    # Cache immutable, compact, per-person predictions; no CAL loaded prior
    # to freezing every GATE model and policy.
    out={}
    for group,fn in [('LEGACY',lambda:legacy_input(a,freeze,bfp,folder,role)),
                     ('SHAMAM',lambda:shamam_input(a,load,role))]:
        paths={tr:a.private/(role+'_'+tr+'.joblib') for tr in TRACKS if tr.startswith(group)}
        for tr,path in paths.items():
            obj=b.load_file(path,fp)
            if obj is not None:out[tr]=obj;log('TOP_REUSE',role,tr,len(obj['T']))
        if all(tr in out for tr in paths):continue
        guard(a);D,scores=fn()
        T=D['t'][['eid','truth','known','unknown_reason','scenario','pcdts']].copy().reset_index(drop=True)
        need(not T.duplicated(['scenario','truth']).any(),'unique person/scenario')
        for tr,path in paths.items():
            if tr in out:continue
            guard(a);obj=dict(T=T,top=compact(D,scores,tr))
            if role=='CAL':obj['stress']=compact(D,scores,tr,True)
            b.checkpoint_file(path,obj,fp);out[tr]=obj
            log('TOP_DONE',role,tr,len(T),obj['top']['X'].shape)
        del D,scores;gc.collect()
    return out
def labels(T,top):
    kn,na,ma=t.reasons(T)
    return np.where(top['good'],0,np.where(kn,1,np.where(na,2,3))).astype(np.int8)
def person_weights(T):
    return 1./T.groupby('truth')['truth'].transform('size').to_numpy(float)
def fit_classifier(a,X,y,w,kind):
    if len(np.unique(y))<2:return None
    if kind=='ET':
        m=ExtraTreesClassifier(n_estimators=100,max_depth=15,min_samples_leaf=15,max_features=.65,n_jobs=a.ml_threads,random_state=51228)
    else:
        m=HistGradientBoostingClassifier(max_iter=120,max_leaf_nodes=23,min_samples_leaf=35,learning_rate=.065,
                l2_regularization=8, early_stopping=False,random_state=51228)
    with threadpool_limits(limits=a.ml_threads):m.fit(X,y,sample_weight=w)
    return m
def fit_gate(a,T,top,ids,variant):
    ids=ids[top['hard'][ids]]
    if len(ids)<100:return None
    y=labels(T,top)[ids];X=top['X'][ids];w=person_weights(T)[ids]
    if (y==0).sum()<40 or (y!=0).sum()<40:return None
    # Weight natural negatives more, explicitly distinguishing natural and
    # masked. The score is a ranking statistic, not a calibrated posterior.
    w0=w*np.choose(y,[1.,3.,48.,24.])
    if variant=='HGB_BINARY':return ('BINARY',fit_classifier(a,X,(y==0).astype(int),w0,'HGB'))
    if variant in ('HGB_OPEN','ET_OPEN'):
        return ('OPEN',fit_classifier(a,X,y,w0,'ET' if variant=='ET_OPEN' else 'HGB'))
    if variant=='HGB_FACTOR':
        m=fit_classifier(a,X,(y<2).astype(int),w*np.choose(y,[1.,1.,48.,24.]),'HGB')
        ix=y<2
        r=fit_classifier(a,X[ix],(y[ix]==0).astype(int),w[ix]*np.where(y[ix]==0,1.,3.),'HGB')
        if m is None or r is None:return None
        return ('FACTOR',m,r)
    raise ValueError(variant)
def proba(m,X,cls):
    if m is None:return np.zeros(len(X))
    ix=np.flatnonzero(m.classes_==cls)
    if len(ix)==0:return np.zeros(len(X))
    return m.predict_proba(X)[:,ix[0]]
def gate_predict(a,top,model,variant):
    if variant=='DIRECT':return np.where(top['hard'],top['score'],-1.)
    if variant=='VOTE3':return np.where(top['hard']&top['agree3'],top['vote_score'],-1.)
    p=np.full(len(top['good']),-1.);ix=np.flatnonzero(top['hard'])
    if model is None or not len(ix):return p
    X=top['X'][ix]
    with threadpool_limits(limits=a.ml_threads):
        if model[0]=='BINARY':z=proba(model[1],X,1)
        elif model[0]=='OPEN':z=proba(model[1],X,0)
        else:z=proba(model[1],X,1)*proba(model[2],X,1)
    p[ix]=z;return p
def oof(a,obj,variant):
    T=obj['T'];top=obj['top'];n=len(T)
    if variant in ('DIRECT','VOTE3'):
        return gate_predict(a,top,None,variant),None
    p=np.full(n,-1.);seen=np.zeros(n,int)
    for i,(tr,va) in enumerate(GroupKFold(5).split(np.zeros(n),groups=T.truth)):
        guard(a);need(set(T.truth.iloc[tr]).isdisjoint(T.truth.iloc[va]),'fold person overlap')
        model=fit_gate(a,T,top,tr,variant)
        p[va]=gate_predict(a,subset(top,va),model,variant);seen[va]+=1
        log('GATE_FOLD',variant,i,len(tr),len(va))
    need((seen==1).all(),'OOF completeness')
    return p,fit_gate(a,T,top,np.arange(n),variant)
def criteria(m,tier):
    if tier=='GOLD':return m['strict_math']
    if tier=='SCREEN':return m['dev_screen']
    cut=.99 if tier=='PRATA99' else .98
    return (m['accepted']>=400)&(m['precision']>=cut)&(m['ci95_lower']>=cut)
def apply(top,p,policy):
    if policy is None:return np.zeros(len(p),bool)
    rule=policy['rule']
    m=top['hard']&(p>=policy['gate'])&(top['score']>=policy['score'])&(top['margin']>=policy['margin'])
    if rule!='ALL':m &= top[rule]
    return m
def scalar(m):return {k:x.item() if hasattr(x,'item') else x for k,x in m.items()}
def search(a,T,top,p):
    kn,na,ma=t.reasons(T);nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    yc=np.column_stack((kn&top['good'],kn&~top['good'],na,ma)).astype(np.int64)
    best={k:None for k in TIERS};keys={k:(0,) for k in TIERS};front={};fkeys={}
    for rule in RULES:
        guard(a);seed=top['hard']&(p>=0)
        if rule!='ALL':seed &= top[rule]
        for s in (0.,.8,.95,.99):
          for margin in (0.,.01,.05,.15,.3):
            ix=np.flatnonzero(seed&(top['score']>=s)&(top['margin']>=margin))
            if not len(ix):continue
            ix=ix[np.argsort(-p[ix],kind='stable')]
            end=np.r_[np.flatnonzero(p[ix][1:]!=p[ix][:-1]),len(ix)-1];cnt=np.cumsum(yc[ix],axis=0)[end]
            acc=cnt.sum(axis=1);pr=cnt[:,0]/acc
            def pol(j):return dict(rule=rule,score=s,margin=margin,gate=float(p[ix[end[j]]]))
            # Diagnostic frontier, including rare high-purity pockets that
            # cannot pass the inherited >=400-acceptance rule.
            for name,ok in [('MAX_PREC_400',acc>=400),('ZERO_ERROR',cnt[:,1:].sum(axis=1)==0),
                            ('ZERO_UNKNOWN',cnt[:,2:].sum(axis=1)==0)]:
                ii=np.flatnonzero(ok)
                if not len(ii):continue
                if name=='MAX_PREC_400':
                    j=int(ii[np.lexsort((-cnt[ii,0],-pr[ii]))[0]]);key=(float(pr[j]),int(cnt[j,0]))
                else:
                    j=int(ii[np.argmax(cnt[ii,0])]);key=(int(cnt[j,0]),float(pr[j]))
                if key>fkeys.get(name,(-1,)):
                    fkeys[name]=key;front[name]=dict(frontier=name,**pol(j),**scalar(t.metrics_counts(*cnt[j],nk,nn,nm)))
            # Preserve exact previous numerical requirements and evaluate
            # all distinct thresholds for feasible tiers, no quantile cap.
            ii=np.flatnonzero((acc>=400)&(pr>=.98))
            if not len(ii) or min(nk,nn,nm)<400:continue
            mm=t.metrics_counts(*cnt[ii].T,nk,nn,nm)
            for tier in TIERS:
                jj=np.flatnonzero(criteria(mm,tier))
                if not len(jj):continue
                j=int(jj[np.lexsort((-mm['ci95_lower'][jj],-mm['projected_ppv_l95_05'][jj],-mm['correct'][jj]))[0]])
                key=(int(mm['correct'][j]),float(mm['projected_ppv_l95_05'][j]),float(mm['ci95_lower'][j]))
                if key>keys[tier]:keys[tier]=key;best[tier]=pol(int(ii[j]))
    for name,r in front.items():
        best['DIAG_'+name]={k:r[k] for k in ('rule','score','margin','gate')}
    return best,list(front.values())
def sample_rows(T,role,track):
    rows=[]
    for view,ix in views(T,role).items():
        S=T.iloc[ix];kn,na,ma=t.reasons(S);m=t.metrics_counts(int(kn.sum()),0,0,0,int(kn.sum()),int(na.sum()),int(ma.sum()))
        rows.append(dict(phase=role,track=track,view=view,groups=len(S),known=int(kn.sum()),
            natural_unknown=int(na.sum()),masked_unknown=int(ma.sum()),unknown=int((na|ma).sum()),
            perfect_gold_possible=bool(m['strict_math']),perfect_ppv_bound05=float(m['projected_ppv_l95_05']),
            independent=False))
    return rows
def assess(T,top,p,role,track,variant,pols):
    rows=[];pcs=[]
    for view,ix in views(T,role).items():
        # OPEN_ENRICHED is a diagnostic challenge without label-informed
        # calibration, using the frozen LONGEST policy for each person.
        policy_view='LONGEST' if view=='OPEN_ENRICHED' else view
        if policy_view not in pols:continue
        S=T.iloc[ix];tt=subset(top,ix);pp=p[ix]
        for tier,policy in pols[policy_view].items():
            mask=apply(tt,pp,policy)
            m=t.met(S,mask,tt['good'])
            rows.append(dict(phase=role,track=track,variant=variant,view=view,tier=tier,
                policy_selected=policy is not None,criteria_pass=bool(tier in TIERS and view!='OPEN_ENRICHED' and criteria(m,tier)),**m))
            if role=='CAL' and view in ('LONGEST','LONG') and tier in (*TIERS,'DIAG_ZERO_ERROR','DIAG_MAX_PREC_400'):
                pc=S.pcdts.tolist()
                for protocol in sorted(set().union(*(set(x) for x in pc))|{'SEM_PCDT'}):
                    jj=np.array([protocol in x if protocol!='SEM_PCDT' else not x for x in pc])
                    if jj.any():pcs.append(dict(phase=role,track=track,variant=variant,view=view,tier=tier,
                        pcdt=protocol,**t.met(S.iloc[np.flatnonzero(jj)],mask[jj],tt['good'][jj])))
    return rows,pcs
def stress_rows(T,top,p,stress,sp,track,variant,pols):
    # All known people become counterfactual unknowns by removing the
    # correct candidate in the cached shortlist. No retrieval reconstruction,
    # no natural labels fabricated. One independent row/person per view.
    rows=[]
    for view,ix in views(T,'CAL').items():
        if view=='OPEN_ENRICHED' or view not in pols:continue
        S=T.iloc[ix];kn,na,ma=t.reasons(S)
        for tier,policy in pols[view].items():
            real=apply(subset(top,ix),p[ix],policy)
            cf=apply(subset(stress,ix),sp[ix],policy)
            for reason,mask,accepted,synthetic in [('NATURAL',na,real,False),('MASKED_SOURCE',ma,real,False),
                                                    ('MASKED_SHORTLIST',kn,cf,True)]:
                n=int(mask.sum());k=int((mask&accepted).sum())
                rows.append(dict(track=track,variant=variant,view=view,tier=tier,reason=reason,groups=n,
                    false_accepts=k,fpr=k/max(1,n),fpr_upper=float(t.cp(k,n,False)),
                    synthetic=synthetic,policy_selected=policy is not None,homologation=False))
    return rows
def plan_sizes():
    rows=[]
    for prior in (.01,.02,.05,.10,.20):
      for recall in (.05,.1,.15,.2,.3,.5,1.):
        f=prior*recall*(1/.99-1)/(1-prior)
        rows.append(dict(prior=prior,recall=recall,max_fpr_optimistic=f,
          min_zero_errors_each_unknown=math.ceil(math.log(.0125)/math.log1p(-f)),
          assumption='zero wrong-known; fixed true recall; lower-bound requirement optimistic'))
    return rows
def worker(a):
    # Verify both frozen data routes, exact package environment, and marker
    # hashes. No new data are fetched; only the already exported DEV subset.
    prior=read(BOLD/'manifest.json')
    j,freeze=d5.bundle_verify(d5.BUNDLE)
    need(prior['bundle_sha256']==sha(d5.BUNDLE/'bundle.json') and prior['versions']==d5.versions(),'V5B cached environment')
    need(prior['code']==d.PIN_D and prior['v5b_code']==d.PIN_B,'V5B parent pins')
    need(read(BOLD/'private/bundle_index/freeze.json')==freeze,'frozen DEV index')
    folder=BOLD/'private/long/GO'
    bfp=dict(manifest=sha(BOLD/'manifest.json'),uf='GO',freeze=sha(BOLD/'private/bundle_index/freeze.json'),
             fit=prior['fit'],gate=prior['gate'],cal=prior['cal'],trees=prior['trees'])
    need(read(folder/'manifest.json')==bfp,'V5B ranker manifest')
    a.old_output=OLD
    load,dfp,dpriv=h.frozen_input(a)
    need(read(D1/'status.json')['status']=='V5D1_COMPLETE','V5D.1 prerequisite')
    def markers(path,match):return {p.name:sha(p) for p in sorted(path.glob(match))}
    fp=dict(code=sha(__file__),v5d1=PIN_H,v5d1_status=sha(D1/'status.json'),v5b=bfp,v5d=dfp,
            v5b_markers=markers(folder,'*_rank.json'),transform=sha(folder/'transform.json'),
            v5d_markers=markers(dpriv,'*_model.json'),
            v5d_pairs={z:sha(dpriv/(z+'.json')) for z in ('GATE_LONG','CAL_LONG')},
            tracks=TRACKS,variants=VARIANTS,packages=d5.versions(),
            sampling='Full verified DEV; one representative/person/scenario; longest fixed and open-enriched diagnostic')
    fp=json.loads(json.dumps(fp,sort_keys=True));d.bind(a.output/'manifest.json',fp)
    a.dev_bundle_verified=True;a.private=b.safe_dir(a.output/'private')
    update(a,'V5D2_RUNNING',stage='GATE_RANK_REUSE',completed=0,planned=len(TRACKS)*len(VARIANTS))
    G=make_compacts(a,fp,freeze,bfp,folder,load,'GATE')
    # Validate role separation on metadata from the verified source without
    # reading CAL pair features or selecting on its outcomes.
    # The upstream bundle verified FIT/GATE/CAL exclusivity.
    pre=[]
    for track,x in G.items():pre.extend(sample_rows(x['T'],'GATE',track))
    v.save_tsv(a.output/'amostragem.tsv',pre);v.save_tsv(a.output/'amostra_necessaria.tsv',plan_sizes())
    rows=[];front=[];rank=[];sels=[];records={}
    for track in TRACKS:
      obj=G[track];T=obj['T'];top=obj['top']
      vs=views(T,'GATE')
      for variant in VARIANTS:
        guard(a);name=track+'__'+variant;path=a.private/(name+'_gate.joblib')
        rec=b.load_file(path,fp)
        if rec is None:
            update(a,'V5D2_RUNNING',stage='GATE_OOF',active=name,completed=len(records))
            log('GATE_START',name)
            p,model=oof(a,obj,variant);pols={};fr=[]
            for view,ix in vs.items():
                if view=='OPEN_ENRICHED':continue
                S=T.iloc[ix];ps,fs=search(a,S,subset(top,ix),p[ix]);pols[view]=ps
                fr.extend(dict(track=track,variant=variant,view=view,**r) for r in fs)
            met,_=assess(T,top,p,'GATE',track,variant,pols)
            rec=dict(model=model,policies=pols,metrics=met,frontiers=fr)
            b.checkpoint_file(path,rec,fp)
        records[name]=rec;rows.extend(rec['metrics']);front.extend(rec['frontiers'])
        # Ranking is based only on the prespecified longest-window design.
        def cnt(tier):
            rr=[r for r in rec['metrics'] if r['view']=='LONGEST' and r['tier']==tier]
            return rr[0]['correct'] if rr and rr[0]['criteria_pass'] else 0
        z=[r for r in rec['frontiers'] if r['view']=='LONGEST' and r['frontier']=='ZERO_ERROR']
        rank.append(dict(track=track,variant=variant,gold=cnt('GOLD'),screen=cnt('SCREEN'),
                         prata99=cnt('PRATA99'),prata98=cnt('PRATA98'),zero_error_correct=z[0]['correct'] if z else 0))
        for view,ps in rec['policies'].items():
            for tier,policy in ps.items():sels.append(dict(track=track,variant=variant,view=view,tier=tier,policy=json.dumps(policy,sort_keys=True)))
        v.save_tsv(a.output/'metricas_gate.tsv',rows);v.save_tsv(a.output/'fronteiras.tsv',front)
        v.save_tsv(a.output/'ranking.tsv',rank);v.save_tsv(a.output/'seletores.tsv',sels)
        log('GATE_DONE',name,rank[-1]);update(a,'V5D2_RUNNING',stage='GATE_OOF',completed=len(records))
    # The longest-view populations differ between SHAMAM and legacy; never
    # rank them directly. Freeze a leader per family, plus all hypothesis
    # settings, before opening CAL. Ranking uses only real policy counts.
    leaders={}
    for family in ('LEGACY','SHAMAM'):
        leaders[family]={}
        for view in (*SCENARIOS,'LONGEST'):
            valid=[r for r in rows if r['track'].startswith(family) and r['view']==view
                   and r['tier'] in ('GOLD','SCREEN') and r['criteria_pass']]
            if not any(r['track'].startswith(family) and r['view']==view for r in rows):continue
            win=max(valid,key=lambda r:(r['tier']=='GOLD',r['correct']),default=None)
            leaders[family][view]=win['track']+'__'+win['variant'] if win else None
    frozen=dict(leaders=leaders,all_policies={name:r['policies'] for name,r in records.items()},
                criteria='unchanged; no comparisons across unequal populations; CAL exposed DEV only')
    d.bind(a.output/'freeze_dev.json',frozen)
    gate_people=set().union(*(set(o['T'].truth) for o in G.values()));del G;gc.collect()
    update(a,'V5D2_RUNNING',stage='CAL_RANK_REUSE',leaders_gate=leaders)
    C=make_compacts(a,fp,freeze,bfp,folder,load,'CAL')
    for track,x in C.items():
        need(set(x['T'].truth).isdisjoint(gate_people),'GATE CAL person overlap')
        pre.extend(sample_rows(x['T'],'CAL',track))
    v.save_tsv(a.output/'amostragem.tsv',pre)
    # Pair matched comparison on the original LONG sample, avoiding an
    # unfair comparison against the larger legacy sample. The representative
    # must be the same episode and the same class in both caches.
    lt=C['LEGACY_HGB']['T'];st=C['SHAMAM_HGB']['T']
    li=np.flatnonzero(lt.scenario.eq('CAL_LONG'));si=np.flatnonzero(st.scenario.eq('CAL_LONG'))
    both=set(lt.eid.iloc[li])&set(st.eid.iloc[si])
    li=li[lt.eid.iloc[li].isin(both).to_numpy()];si=si[st.eid.iloc[si].isin(both).to_numpy()]
    li=li[np.argsort(lt.eid.iloc[li].to_numpy())];si=si[np.argsort(st.eid.iloc[si].to_numpy())]
    need(np.array_equal(lt.iloc[li][['eid','truth','known','unknown_reason']].to_numpy(),
                        st.iloc[si][['eid','truth','known','unknown_reason']].to_numpy()),'paired LONG labels')
    paired_ix={'LEGACY':li,'SHAMAM':si}
    metrics=[];pc=[];stress=[];compar=[];complete=0
    for track in TRACKS:
      obj=C[track];T=obj['T'];top=obj['top'];counter=obj['stress']
      for variant in VARIANTS:
        guard(a);name=track+'__'+variant;path=a.private/(name+'_cal.joblib')
        rec=b.load_file(path,fp)
        if rec is None:
            r=records[name];p=gate_predict(a,top,r['model'],variant);sp=gate_predict(a,counter,r['model'],variant)
            mm,pp=assess(T,top,p,'CAL',track,variant,r['policies'])
            zz=stress_rows(T,top,p,counter,sp,track,variant,r['policies'])
            ix=paired_ix[track.split('_',1)[0]];cmp=[]
            if len(ix):
                T0=T.iloc[ix];tp=subset(top,ix)
                for tier,policy in r['policies']['LONG'].items():
                    m=t.met(T0,apply(tp,p[ix],policy),tp['good'])
                    cmp.append(dict(track=track,variant=variant,tier=tier,scope='MATCHED_LONG_EPISODE_DEV',
                                    policy_selected=policy is not None,**m))
            rec=dict(metrics=mm,pcdt=pp,stress=zz,paired=cmp);b.checkpoint_file(path,rec,fp)
        metrics.extend(rec['metrics']);pc.extend(rec['pcdt']);stress.extend(rec['stress']);compar.extend(rec['paired']);complete+=1
        v.save_tsv(a.output/'metricas.tsv',metrics);v.save_tsv(a.output/'pcdt.tsv',pc);v.save_tsv(a.output/'desconhecidos_stress.tsv',stress);v.save_tsv(a.output/'comparacao_pareada.tsv',compar)
        update(a,'V5D2_RUNNING',stage='CAL_AUDIT',cal_completed=complete,active=name);log('CAL_DONE',name,complete)
    summary=[r for r in metrics if r['view']=='LONGEST' and r['tier'] in ('GOLD','SCREEN') and r['policy_selected']]
    update(a,'V5D2_COMPLETE',stage='COMPLETE',cal_completed=complete,leaders_gate=leaders,
           qualified_cal=summary,sampling=[r for r in pre if r['view'] in ('LONGEST','OPEN_ENRICHED') and r['track'] in ('LEGACY_HGB','SHAMAM_HGB')],
           warning='Development only. Repeated scenarios depend on the same people; no inflated sample. Shortlist-masked stress is not native unknown or independent; no production links.')

def pack(a):
    files=[]
    for n in ('status.json','amostragem.tsv','amostra_necessaria.tsv','ranking.tsv','metricas_gate.tsv','metricas.tsv','fronteiras.tsv',
              'seletores.tsv','pcdt.tsv','desconhecidos_stress.tsv','comparacao_pareada.tsv','freeze_dev.json','resources.json'):
        p=a.output/n
        if p.is_file():files.append((p,n))
    need(files,'no aggregate results')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p,n in files:tar.add(p,arcname=n,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)

def selftest(a):
    # Numerical/synthetic fixture: no data reads, independent person-level
    # denominators, tied thresholds, false natural rejection, stress removal,
    # and grouped five-fold training.
    rng=np.random.default_rng(52)
    n=1800
    T=pd.DataFrame(dict(truth=[f'x{i}' for i in range(n)],eid=[f'e{i}' for i in range(n)],
        known=np.arange(n)<600,unknown_reason=np.repeat(['KNOWN','NATURAL','MASKED'],600),
        scenario='GATE_LONG',pcdts=[()] *n))
    R=T.copy();R.scenario='GATE_XLONG'
    T2=pd.concat([T,R],ignore_index=True);T2.loc[1800:1899,'known']=False;T2.loc[1800:1899,'unknown_reason']='NATURAL'
    vv=views(T2,'GATE');need(len(vv['LONGEST'])==n and len(vv['OPEN_ENRICHED'])==n,'one person')
    good=T.known.to_numpy();top=dict(good=good,hard=np.ones(n,bool),score=np.where(good,.99,.5),margin=np.where(good,.8,.05),
      clinical=np.ones(n,bool),dual=np.ones(n,bool),pool=np.ones(n,bool),agree3=np.ones(n,bool),base_agree=np.ones(n,bool),
      vote_score=np.where(good,.99,.5),X=np.column_stack([good.astype(float),rng.normal(size=n)]))
    p=top['score'];ps,fr=search(a,T,top,p)
    need(ps['SCREEN'] is not None and ps['GOLD'] is None,'statistical gate preserved')
    need(t.met(T,apply(top,p,ps['SCREEN']),good)['wrong_unknown']==0,'screen false unknown')
    p2=p.copy();p2[600]=.99;top2={**top,'score':p2,'margin':np.full(n,.8)}
    ps2,_=search(a,T,top2,p2);need(ps2['SCREEN'] is None,'tied natural impostor rejected')
    # grouped OOF classifier fit / predict; strata share person across scenarios.
    Z=pd.concat([T,T.assign(scenario='GATE_XLONG')],ignore_index=True)
    topz={k:np.concatenate([x,x]) for k,x in top.items()}
    topz['good'][550:600]=False;topz['good'][2350:2400]=False
    pp,mm=oof(a,dict(T=Z,top=topz),'HGB_FACTOR')
    need(mm is not None and len(pp)==len(Z) and np.isfinite(pp).all(),'factor gate')
    # top index ordering and synthetic mask basic control.
    D={'t':T.iloc[:2], 'ep':np.array([0,0,1,1]), 'y':np.array([1,0,1,0],bool)}
    sc=np.array([.9,.8,.95,.5]);lead=select_top(D,sc,True)
    need(np.array_equal(lead,[0,2]),'top rank')
    need(np.array_equal(select_top(D,np.where(D['y'],-1,sc),False),[1,3]),'truth removal')
    log('SELFTEST_OK V5D2 grouped OOF, fixed person denominators, cutoff ties, inherited bounds, mask')

def main():
    os.umask(0o077)
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('worker','self-test','pack','resources'))
    p.add_argument('--output',type=Path,default=P);p.add_argument('--archive',type=Path)
    p.add_argument('--budget-min',type=int,default=300);p.add_argument('--ml-threads',type=int,default=4)
    p.add_argument('--memory',default='8GB');p.add_argument('--min-free-gib',type=int,default=6)
    p.add_argument('--max-rss-gib',type=int,default=18);p.add_argument('--max-cache-gib',type=int,default=80)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.uf='GO'
    if a.mode=='resources':print(json.dumps(h.resources('pipeta')));return
    a.output=b.safe_dir(a.output);a.cache=b.safe_dir(a.output/'cache')
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    need(sha(h.__file__)==PIN_H and sha(d.__file__)==h.PIN and sha(b.__file__)==d.PIN_B and sha(d5.__file__)==d.PIN_D,'pinned code')
    if a.mode=='self-test':
        a.fixture=True;selftest(a);return
    need(os.uname().nodename.split('.')[0]=='pipeta','pipeta only')
    b.guard=h.guard
    with contextlib.ExitStack() as st:
        d5.lock(st,a.output,True)
        for root in (d5.BUNDLE,BOLD,OLD,D1,d.BUNDLE/'GO'):
            need(root.is_dir(),'missing frozen cache '+str(root));d5.lock(st,root,False)
        atomic(a.output/'resources.json',h.resources())
        try:worker(a)
        except (b.Budget,KeyboardInterrupt) as e:
            update(a,'V5D2_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:
            update(a,'V5D2_FAILED',error_type=type(e).__name__);raise

if __name__=='__main__':main()
