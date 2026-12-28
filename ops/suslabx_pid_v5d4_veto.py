#!/usr/bin/env python3
"""V5D.4 GO: adversarial open-set vetoes, reuse rankers and compact DEV.
Counterfactual shortlist removal is training/stress only, not natural evidence.
No reserve, source export, new candidate generation or production writes.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,contextlib,gc,json,tarfile,time
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d2_open_set as o
b=o.b;h=o.h;d=o.d;t=o.t;v=o.v;d5=o.d5
need=o.need;sha=o.sha;read=o.read;atomic=o.atomic;log=o.log
identity=o.identity
OUT=Path('/var/tmp/erlen_v5d4_pipeta_ferre')
PIN='cdc302930b8f19118edd799a11f82398adf693019cfe69c3def60919eb1e01e7'
CONFIGS=('NATIVE_HGB','STRESS_HGB','HARD_HGB','HARD_ET')
TRACKS=o.TRACKS
def guard(a):h.guard(a)
def status(a,s,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=s,uf='GO',scope='EXPOSED_DEV_ONLY',elapsed_minutes=round((time.monotonic()-a.start)/60,2),
       production_assignments=0,test_consumed=False,independent_test_required=True,**a.progress))
def model(a,X,y,w,kind):
    need(np.unique(y).size==2 and np.isfinite(X).all(),'expert training')
    guard(a)
    if kind=='ET':
        m=ExtraTreesClassifier(n_estimators=120,max_depth=14,min_samples_leaf=12,max_features=.65,
                              n_jobs=a.ml_threads,random_state=52812)
    else:
        m=HistGradientBoostingClassifier(max_iter=110,max_leaf_nodes=15,min_samples_leaf=20,learning_rate=.06,
                            l2_regularization=12,early_stopping=False,random_state=52812)
    with threadpool_limits(limits=a.ml_threads):m.fit(X,y,sample_weight=w)
    guard(a);return m
def fit(a,T,top,stress,ids,config):
    """Separate binary experts: valid top vs wrong-known, natural, masked.
    An optional fourth specializes in uncaptured truths via shortlist removal.
    Each expert compares positives to its own negative type, never sees label
    or reason as input; scores are rankings, not posterior probabilities.
    """
    ids=np.asarray(ids);y=o.labels(T,top)
    pos=ids[(y[ids]==0)&top['hard'][ids]]
    if len(pos)<40:return None
    need(stress is None or not stress['good'].any(),'counterfactual truth remains')
    w=o.person_weights(T);experts=[]
    specs=[('WRONG_KNOWN',1,top),('NATURAL',2,top),('MASKED',3,top)]
    if config!='NATIVE_HGB':
        need(stress is not None,'missing GATE counterfactual')
        specs.append(('COUNTERFACTUAL',0,stress))
    for name,cl,neg in specs:
        jj=ids[neg['hard'][ids] & ((T.known.to_numpy(bool)[ids]) if name=='COUNTERFACTUAL' else (y[ids]==cl))]
        if len(jj)<20:
            log('VETO_TOO_FEW_NEGATIVES',config,name,len(jj));return None
        X=np.concatenate((top['X'][pos],neg['X'][jj]))
        yy=np.r_[np.ones(len(pos),np.int8),np.zeros(len(jj),np.int8)]
        wp=w[pos].copy();wn=w[jj].copy()
        if config.startswith('HARD'):
            # Upweight high-confidence impostors, not easy negatives.
            # Only frozen rank evidence; no CAL, in-fold future outcomes or IDs.
            s=np.clip(neg['score'][jj],0,1);m=np.clip(neg['margin'][jj],0,1)
            wn*=1+12*s**4*(.25+m)
        # Equal positive/negative total mass prior to extra hard-mining penalty.
        # Normalize mean weight so HGB regularization is comparable.
        wp*=len(pos)/wp.sum()
        base=w[jj].sum()
        wn*=len(pos)/base
        ww=np.r_[wp,wn];ww*=len(ww)/ww.sum()
        experts.append((name,model(a,X,yy,ww,'ET' if config.endswith('ET') else 'HGB')))
    return experts
def predict(a,top,models):
    p=np.full(len(top['hard']),-1.,float);ix=np.flatnonzero(top['hard'])
    if models is None or not len(ix):return p
    X=top['X'][ix];scores=[]
    with threadpool_limits(limits=a.ml_threads):
        for name,m in models:
            guard(a)
            if hasattr(m,'n_jobs'):m.n_jobs=a.ml_threads
            scores.append(o.proba(m,X,1))
    p[ix]=np.min(scores,axis=0)
    return p
def oof(a,obj,stress,config):
    T=obj['T'];top=obj['top'];n=len(T)
    p=np.full(n,-1.);seen=np.zeros(n,int)
    for i,(tr,va) in enumerate(GroupKFold(5).split(np.zeros(n),groups=T.truth)):
        guard(a);need(set(T.truth.iloc[tr]).isdisjoint(T.truth.iloc[va]),'person overlap')
        m=fit(a,T,top,stress,tr,config)
        p[va]=predict(a,o.subset(top,va),m);seen[va]+=1
        log('VETO_FOLD',config,i,len(tr),len(va),m is not None);del m;gc.collect()
    need((seen==1).all(),'OOF completeness')
    return p,fit(a,T,top,stress,np.arange(n),config)
def old_inputs(a,role,track,fp):
    p=o.P/'private'/(role+'_'+track+'.joblib')
    obj=b.load_file(p,fp);need(obj is not None,'missing V5D2 compact '+p.name)
    need(not obj['T'].duplicated(['scenario','truth']).any(),'duplicate target')
    return obj
def counterfactual(a,group,fp,prior,G):
    """Reuse fixed rankers; no candidate retrieval. Remove true pair before
    selecting the best competitor. Reproduce cached GATE feature matrices
    first to detect drift. Never generate from CAL for training."""
    paths={tr:a.private/('GATE_STRESS_'+tr+'.joblib') for tr in TRACKS if tr.startswith(group)}
    out={tr:b.load_file(p,fp) for tr,p in paths.items()}
    if all(x is not None for x in out.values()):return out
    if group=='LEGACY':
        _,freeze=d5.bundle_verify(d5.BUNDLE);folder=o.BOLD/'private/long/GO'
        need(read(folder/'manifest.json')==prior['v5b'] and sha(folder/'transform.json')==prior['transform'],'legacy frozen rankers')
        actual={p.name:sha(p) for p in sorted(folder.glob('*_rank.json'))}
        need(actual==prior['v5b_markers'],'legacy rank marker change')
        a.dev_bundle_verified=True
        D,scores=o.legacy_input(a,freeze,prior['v5b'],folder,'GATE')
    else:
        a.old_output=o.OLD
        load,dfp,priv=h.frozen_input(a)
        need(dfp==prior['v5d'],'SHAMAM frozen manifest')
        need({p.name:sha(p) for p in sorted(priv.glob('*_model.json'))}==prior['v5d_markers'],'SHAMAM model change')
        need(sha(priv/'GATE_LONG.json')==prior['v5d_pairs']['GATE_LONG'],'SHAMAM pair change')
        D,scores=o.shamam_input(a,load,'GATE')
    for tr,path in paths.items():
        guard(a)
        T=D['t'][['eid','truth','known','unknown_reason','scenario','pcdts']].reset_index(drop=True)
        need(T.equals(G[tr]['T']),'GATE target alignment')
        orig=o.compact(D,scores,tr)
        for k in ('good','hard','score','margin','X'):
            same=np.array_equal(orig[k],G[tr]['top'][k]) if k in ('good','hard') else np.allclose(orig[k],G[tr]['top'][k],atol=2e-6,rtol=1e-6)
            need(same,'GATE cached replay mismatch '+tr+' '+k)
        del orig
        if out[tr] is None:
            out[tr]=o.compact(D,scores,tr,True)
            need(not out[tr]['good'].any(),'counterfactual truth survived')
            b.checkpoint_file(path,out[tr],fp);log('GATE_STRESS_DONE',tr,len(T))
    del D,scores;gc.collect()
    return out
def worker(a):
    prior=read(o.P/'manifest.json')
    st=read(o.P/'status.json')
    need(st['status']=='V5D2_COMPLETE' and st['test_consumed'] is False and prior['code']==PIN and prior['packages']==d5.versions(),'V5D2 prerequisite')
    # Fingerprint every input cache marker and original frozen evaluation.
    fp=dict(code=sha(__file__),parent=PIN,parent_manifest=sha(o.P/'manifest.json'),parent_status=sha(o.P/'status.json'),
      parent_freeze=sha(o.P/'freeze_dev.json'),packages=d5.versions(),configs=CONFIGS,
      markers={p.name:sha(p) for p in sorted((o.P/'private').glob('*.json'))})
    fp=json.loads(json.dumps(fp,sort_keys=True));d.bind(a.output/'manifest.json',fp)
    a.private=b.safe_dir(a.output/'private')
    status(a,'V5D4_RUNNING',stage='GATE_REUSE',completed=0,planned=len(CONFIGS)*len(TRACKS))
    G={tr:old_inputs(a,'GATE',tr,prior) for tr in TRACKS}
    gate_people=set().union(*(set(x['T'].truth) for x in G.values()))
    stress={}
    for group in ('LEGACY','SHAMAM'):
        status(a,'V5D4_RUNNING',stage='GATE_COUNTERFACTUAL',active=group)
        stress.update(counterfactual(a,group,fp,prior,G))
    rows=[];front=[];selectors=[];frozen={};sampling=[]
    for tr in TRACKS:
        obj=G[tr];T=obj['T'];top=obj['top'];sampling.extend(o.sample_rows(T,'GATE',tr))
        for cfg in CONFIGS:
            guard(a);name=tr+'__'+cfg;path=a.private/(name+'_gate.joblib')
            status(a,'V5D4_RUNNING',stage='GATE_OOF',active=name,completed=len(frozen))
            rec=b.load_file(path,fp)
            if rec is None:
                p,m=oof(a,obj,stress[tr],cfg);pols={};fr=[]
                for view,ix in o.views(T,'GATE').items():
                    if view=='OPEN_ENRICHED':continue
                    ps,fs=o.search(a,T.iloc[ix],o.subset(top,ix),p[ix]);pols[view]=ps
                    fr.extend(dict(track=tr,variant=cfg,view=view,**x) for x in fs)
                met,_=o.assess(T,top,p,'GATE',tr,cfg,pols)
                rec=dict(model=m,policies=pols,metrics=met,frontiers=fr)
                b.checkpoint_file(path,rec,fp)
            frozen[name]=rec['policies'];rows.extend(rec['metrics']);front.extend(rec['frontiers'])
            for view,ps in rec['policies'].items():
                for tier,pol in ps.items():selectors.append(dict(track=tr,variant=cfg,view=view,tier=tier,policy=json.dumps(pol,sort_keys=True)))
            v.save_tsv(a.output/'metricas_gate.tsv',rows);v.save_tsv(a.output/'fronteiras.tsv',front)
            v.save_tsv(a.output/'seletores.tsv',selectors)
            log('GATE_DONE',name,len(frozen),'/',len(CONFIGS)*len(TRACKS))
            del rec;gc.collect()
    # Freeze ALL GATE hypotheses before reading CAL. Baseline policies already
    # frozen by V5D2, also replayed for matched comparison.
    d.bind(a.output/'freeze_dev.json',dict(policies=frozen,scope='DEV ONLY'))
    del G,stress;gc.collect()
    status(a,'V5D4_RUNNING',stage='CAL_AUDIT',completed=len(frozen),cal_completed=0)
    metrics=[];pc=[];sr=[];ranking=[];done=0
    for tr in TRACKS:
        obj=old_inputs(a,'CAL',tr,prior);T=obj['T'];top=obj['top'];cf=obj['stress']
        need(set(T.truth).isdisjoint(gate_people),'CAL/GATE overlap')
        sampling.extend(o.sample_rows(T,'CAL',tr))
        for cfg in (*CONFIGS,'BASE_DIRECT','BASE_HGB_OPEN'):
            guard(a);name=tr+'__'+cfg;path=a.private/(name+'_cal.joblib')
            status(a,'V5D4_RUNNING',stage='CAL_AUDIT',active=name,cal_completed=done)
            rec=b.load_file(path,fp)
            if rec is None:
                if cfg.startswith('BASE_'):
                    old=cfg.removeprefix('BASE_');r=b.load_file(o.P/'private'/(tr+'__'+old+'_gate.joblib'),prior)
                    need(r is not None,'baseline frozen policy')
                    p=o.gate_predict(a,top,r['model'],old);sp=o.gate_predict(a,cf,r['model'],old)
                else:
                    r=b.load_file(a.private/(name+'_gate.joblib'),fp);need(r is not None,'new frozen policy')
                    p=predict(a,top,r['model']);sp=predict(a,cf,r['model'])
                mm,pp=o.assess(T,top,p,'CAL',tr,cfg,r['policies'])
                zz=o.stress_rows(T,top,p,cf,sp,tr,cfg,r['policies'])
                rec=dict(metrics=mm,pcdt=pp,stress=zz);b.checkpoint_file(path,rec,fp);del r
            metrics.extend(rec['metrics']);pc.extend(rec['pcdt']);sr.extend(rec['stress']);done+=1
            for r in rec['metrics']:
                if r['tier'] in ('GOLD','SCREEN','DIAG_ZERO_ERROR','DIAG_ZERO_UNKNOWN','DIAG_MAX_PREC_400') and r['policy_selected']:
                    ranking.append(r)
            v.save_tsv(a.output/'metricas.tsv',metrics);v.save_tsv(a.output/'pcdt.tsv',pc)
            v.save_tsv(a.output/'desconhecidos_stress.tsv',sr);v.save_tsv(a.output/'ranking.tsv',ranking)
            v.save_tsv(a.output/'amostragem.tsv',sampling)
            log('CAL_DONE',name,done);del rec;gc.collect()
        del obj,T,top,cf;gc.collect()
    v.save_tsv(a.output/'amostra_necessaria.tsv',o.plan_sizes())
    gold=[r for r in ranking if r['tier']=='GOLD' and r['criteria_pass']]
    screen=[r for r in ranking if r['tier']=='SCREEN' and r['criteria_pass']]
    status(a,'V5D4_COMPLETE',stage='COMPLETE',completed=len(frozen),cal_completed=done,
           gold_dev=gold,screen_dev=screen,warning='CAL previously exposed; no independent homologation. Synthetic negatives never increase evaluation denominators. Compare within same track/view.')
def selftest(a):
    rng=np.random.default_rng(14);n=1500
    reason=np.repeat(['KNOWN','NATURAL','MASKED'],n//3);kn=reason=='KNOWN'
    good=kn.copy();good[:100]=False
    T=pd.DataFrame(dict(truth=[str(i) for i in range(n)],eid=[str(i) for i in range(n)],known=kn,unknown_reason=reason,scenario='GATE_LONG',pcdts=[()]*n))
    X=np.column_stack((good.astype(float),rng.normal(size=n)))
    top=dict(good=good,hard=np.ones(n,bool),score=np.where(good,.99,.8),margin=np.where(good,.8,.1),
      X=X,clinical=np.ones(n,bool),dual=np.ones(n,bool),pool=np.ones(n,bool),agree3=np.ones(n,bool),base_agree=np.ones(n,bool))
    cf={**top,'good':np.zeros(n,bool),'X':np.column_stack((np.zeros(n),X[:,1]))}
    for cfg in CONFIGS:
        m=fit(a,T,top,cf,np.arange(n),cfg);need(m is not None,'fixture expert fit')
        p=predict(a,top,m);z=predict(a,cf,m)
        need(np.median(p[good])>np.median(p[~good]) and np.median(p[good])>np.median(z),'fixture separation')
    p,m=oof(a,dict(T=T,top=top),cf,'STRESS_HGB')
    need(len(p)==n and np.isfinite(p).all() and m is not None,'OOF fixture')
    policies,_=o.search(a,T,top,p)
    need(policies['GOLD'] is None,'small fixture not GOLD')
    log('SELFTEST_OK V5D4 experts, hard negatives, grouped OOF, fixed precision guard')
def main():
    os.umask(0o077);p=argparse.ArgumentParser();p.add_argument('mode',choices=('worker','self-test','pack'))
    p.add_argument('--output',type=Path,default=OUT);p.add_argument('--archive',type=Path)
    p.add_argument('--budget-min',type=int,default=300);p.add_argument('--ml-threads',type=int,default=2)
    p.add_argument('--memory',default='8GB');p.add_argument('--min-free-gib',type=int,default=6)
    p.add_argument('--max-rss-gib',type=int,default=18);p.add_argument('--max-cache-gib',type=int,default=80)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.uf='GO'
    a.output=b.safe_dir(a.output);a.cache=b.safe_dir(a.output/'cache')
    if a.mode=='pack':need(a.archive is not None,'archive');o.pack(a);return
    need(sha(o.__file__)==PIN and sha(h.__file__)==o.PIN_H and sha(d.__file__)==h.PIN and sha(b.__file__)==d.PIN_B and sha(d5.__file__)==d.PIN_D,'pinned parents')
    if a.mode=='self-test':a.fixture=True;selftest(a);return
    need(os.uname().nodename.split('.')[0]=='pipeta','pipeta only')
    need(1<=a.ml_threads<=2,'pipeta thread cap')
    b.guard=h.guard
    with contextlib.ExitStack() as stack:
        d5.lock(stack,a.output,True)
        for root in (o.P,d5.BUNDLE,o.BOLD,o.OLD,o.D1,d.BUNDLE/'GO'):
            need(root.is_dir(),'missing frozen input '+str(root));d5.lock(stack,root,False)
        atomic(a.output/'resources.json',h.resources())
        try:worker(a)
        except (b.Budget,KeyboardInterrupt) as e:
            status(a,'V5D4_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:
            status(a,'V5D4_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
