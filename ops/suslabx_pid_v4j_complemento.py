#!/usr/bin/env python3
"""V4J: DEV-only, cross-ranker evidence + raw/numeric SVD, full cached GATE.
5-fold person-group OOF. All CAL/GATE already exposed. Optimize prospective
incremental yield over frozen V4H union at identical acceptance constraints.
No reserved sample is opened; no patient-ID assignments or target exports.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,fcntl,gc,itertools,json,time
from pathlib import Path
from types import SimpleNamespace
import numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,RandomForestClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v4h_cache as h
g=h.g;f=h.f;e=h.e;b=h.b;need=f.need;sha=f.v.sha;log=f.log
H_PIN='0b59de2ca5fa04480be5e02baaa09ec30988b4fc2676620c36fc8c615e296861'
ZS=h.ZS;FOCAL=('SVD_ALL_RF','SVD_ALL_HGB','SVD_ALL_ET','SVD_ALL_ENS')
VIEWS=h.CONFIGS
CROSS=('score','margin','score_second','has_runner','dual_top','cep_birth_top','ncand','cep_n','union_n',
       'cep_target_n','comp_precise','comp_clinical','comp_dual','clinical_top','top_birth_gap','top_gap_months',
       'top_last_meds_j','top_last_cids_j','top_last_regimens_j','top_last_dose_patterns_j','top_svd_cos64')
# Fixed breadth-first queue: first open HGB + tree diversity, then SVD,
# all-view full numeric metadata, and stronger unknown penalty.
EXPS=[
 ('SVD_ALL_RF','HGB','CROSS',False,24,True),
 ('SVD_ALL_RF','HGB','CROSS',True,24,True),
 ('SVD_ALL_HGB','ET','CROSS',False,24,False),
 ('SVD_ALL_HGB','ET','CROSS',True,24,False),
 ('SVD_ALL_RF','RF','CROSS',False,24,False),
 ('SVD_ALL_RF','RF','CROSS',True,24,False),
 ('SVD_ALL_HGB','HGB','CROSS',True,24,True),
 ('SVD_ALL_ET','HGB','CROSS',False,24,True),
 ('SVD_ALL_RF','ET','CROSS',True,24,False),
 ('SVD_ALL_ENS','HGB','CROSS',False,24,True),
 ('SVD_ALL_HGB','RF','CROSS',True,24,False),
 ('SVD_ALL_RF','HGB','FULL',True,48,True),
 ('SVD_ALL_HGB','ET','FULL',False,48,False),
 ('SVD_ALL_ET','RF','CROSS',False,48,False),
 ('SVD_ALL_ENS','ET','CROSS',True,48,False),
 ('SVD_ALL_RF','HGB','FULL',False,12,False),
 ('SVD_ALL_HGB','HGB','FULL',True,12,True),
 ('SVD_ALL_ET','HGB','CROSS',True,48,True),
 ('SVD_ALL_ENS','RF','CROSS',True,24,False),
]
CUT=np.unique(np.r_[h.CUT,np.arange(.025,.5,.025),np.arange(.55,.8,.05)])
RULES=('ALL','DUAL','CLINICAL','UNIQUE','STRONG','POOL8')
PAIRS=(.5,.8,.95);MARGINS=(.02,.10,.20,.30,.40,.55,.70);VOTES=(0,2,3,4)
class BudgetStop(Exception):pass
def check(a):
    if time.monotonic()-a.start>=a.budget_min*60:raise BudgetStop()
def cached(a,p):return g.cached(a,p)
def save(a,p,obj):g.save(a,p,obj)
def exp_id(x):
    n,k,view,sv,w,op=x
    return n+'__'+k+'_'+view+('_SVD64' if sv else '_RAW')+'_W'+str(w)+('_OPEN' if op else '_BIN')
def new_model(a,k,seed):
    if k=='HGB':return HistGradientBoostingClassifier(max_iter=180,learning_rate=.055,max_leaf_nodes=47,
        min_samples_leaf=45,l2_regularization=6,early_stopping=False,random_state=seed)
    cls=RandomForestClassifier if k=='RF' else ExtraTreesClassifier
    return cls(n_estimators=a.trees,max_depth=20 if k=='RF' else 24,min_samples_leaf=6,
        max_features=.5 if k=='RF' else .7,n_jobs=a.ml_threads,random_state=seed)
def learn(a,X,y,kn,why,k,sv,w,op,seed):
    need(len(np.unique(y))==2 and len(np.unique(kn))==2 and len(np.unique(y[kn]))==2,'fit classes')
    with threadpool_limits(limits=a.ml_threads):
        if sv:
            tr=h.fit_transform(X,64);xx=h.transform(X,tr)
        else:tr=None;xx=h.numeric(X)[0]
        weights=np.where(kn,1.,np.where(why=='NATURAL',float(w),float(w)/2))
        first=new_model(a,k,seed)
        if op:
            first.fit(xx,kn.astype(np.int8),sample_weight=weights)
            second=new_model(a,k,seed+1).fit(xx[kn],y[kn])
        else:
            first.fit(xx,y,sample_weight=weights);second=None
    return {'transform':tr,'first':first,'second':second}
def predict(a,X,obj):
    with threadpool_limits(limits=a.ml_threads):
        x=h.transform(X,obj['transform']) if obj['transform'] is not None else h.numeric(X)[0]
        z=obj['first'].predict_proba(x)[:,1]
        if obj['second'] is not None:z*=obj['second'].predict_proba(x)[:,1]
    return z
def align(t,c):
    idx=pd.Index(t.eid);j=idx.get_indexer(c.eid)
    need(idx.is_unique and len(t)==len(c) and (j>=0).all(),'episode alignment')
    for k in ('truth','known','unknown_reason'):need(np.array_equal(t[k].to_numpy()[j],c[k].to_numpy()),'labels changed '+k)
    return j
def get_compact(a,name):
    return h.augment_votes(h.compact(a.hh,name),a.votes)
def prepare(a):
    # Canonical order for all views is the frozen RF cache; raw IDs are used
    # only for group splitting, alignment, equality and evaluation.
    rr=get_compact(a,FOCAL[0]);can={z:t[['eid','truth','known','unknown_reason']].copy() for z,t in rr.items()}
    del rr
    base_parts={z:[] for z in ZS};by={}
    for p in a.base['policy']:
        name=p['config']
        if name not in by:by[name]=get_compact(a,name)
        for z,t in by[name].items():
            j=align(t,can[z]);base_parts[z].append((h.mask(t,p)[j],t.best_ref.to_numpy()[j],t.top_correct.to_numpy(bool)[j]))
    base={}
    for z,ps in base_parts.items():
        m,ref,ok,conf=combine(ps);co=h.Counter(can[z].assign(top_correct=ok));met=co.detail(m,ok)
        need(met==a.base['metrics'][z],'frozen baseline mismatch '+z)
        base[z]=(m,ref,ok,conf)
    del by;gc.collect()
    # Build cross summary once; only numeric scores and agreement bits.
    cross={z:[] for z in ZS};labels=[];refs={z:{} for z in ZS}
    for name in VIEWS:
        for iz,z in enumerate(ZS):
            t,meta=h.source(a,a.v4g/'private'/f'score_{name}_{z}.joblib');j=align(t,can[z])
            keys=[k for k in CROSS if k in t]
            if iz==0:expected=keys;labels.extend(['CROSS::'+name+'::'+k for k in keys])
            else:need(keys==expected,'cross column order')
            cross[z].append(t[keys].to_numpy(np.float32)[j])
            refs[z][name]=t.best_ref.to_numpy()[j]
            del t
        log('CROSS_VIEW',name);gc.collect()
    for z in ZS:cross[z]=np.column_stack(cross[z])
    return can,base,cross,labels,refs
def same_ref(a,b):
    valid=pd.notna(a)&pd.notna(b);out=np.zeros(len(a),bool);out[valid]=a[valid]==b[valid];return out
def combine(parts):
    m,ref,ok=parts[0];m=m.copy();ref=ref.copy();ok=ok.copy();conf=np.zeros(len(m),bool)
    for q,r,c in parts[1:]:
        ii=np.flatnonzero(m&q)
        conf[ii]|=ref[ii]!=r[ii]
        new=q&~m;ref[new]=r[new];ok[new]=c[new];m|=q
    return m&~conf,ref,ok,conf
def input_matrix(a,name,view,can,cross,labels,refs):
    # All eligible numerical tuple/meta attributes of the focal ranker.
    # FULL concatenates all six rankers' complete numerical meta vectors.
    # No reference string, true label, outcome or target-derived gate score.
    names=[name] if view=='CROSS' else list(VIEWS)
    mats={z:[] for z in ZS};cols=[]
    for n in names:
        for iz,z in enumerate(ZS):
            t,meta=h.source(a,a.v4g/'private'/f'score_{n}_{z}.joblib')
            need(not set(meta)&{'eid','truth','ref','best_ref','known','top_correct','unknown_reason','y'},'label feature')
            if iz==0:expected=meta;cols.extend([n+'::'+k for k in meta])
            else:need(meta==expected,'metadata column order')
            j=align(t,can[z]);mats[z].append(t[meta].to_numpy(np.float32)[j]);del t
        gc.collect()
    if view=='CROSS':cols+=labels
    cols+=['AGREE::'+n for n in VIEWS]+['VOTES','N_VIEWS_WITH_CANDIDATE']
    for z in ZS:
        r=refs[z][name]
        bits=np.column_stack([same_ref(r,refs[z][n]) for n in VIEWS]).astype(np.float32)
        nv=np.sum([pd.notna(refs[z][n]) for n in VIEWS],axis=0).astype(np.float32)
        parts=mats[z]+([cross[z]] if view=='CROSS' else [])+[bits,bits.sum(axis=1),nv]
        mats[z]=np.column_stack(parts).astype(np.float32,copy=False)
        need(mats[z].shape==(len(can[z]),len(cols)) and len(cols)==len(set(cols)),'matrix shape')
    return mats,cols
def fit_experiment(a,spec,can,cross,labels,refs):
    name,k,view,sv,w,op=spec;eid=exp_id(spec);priv=a.output/'private';p=priv/(eid+'.joblib')
    old=cached(a,p)
    if old is not None:return old
    rr=get_compact(a,name)
    t=pd.concat([rr[z].iloc[align(rr[z],can[z])] for z in f.GATE],ignore_index=True)
    Xz,cols=input_matrix(a,name,view,can,cross,labels,refs)
    X=np.concatenate([Xz.pop(z) for z in f.GATE]);y=t.top_correct.to_numpy(np.int8)
    kn=t.known.to_numpy(bool);why=t.unknown_reason.astype(str).to_numpy();elig=t.best_ref.notna().to_numpy()
    probs=np.full(len(t),np.nan);splitter=GroupKFold(n_splits=5)
    log('FIT',eid,'rows',len(t),'eligible',int(elig.sum()),'features',len(cols),'groups',t.truth.nunique())
    for i,(tr,va) in enumerate(splitter.split(X,groups=t.truth)):
        need(not set(t.truth.iloc[tr])&set(t.truth.iloc[va]),'fold group overlap')
        tr=tr[elig[tr]];va=va[elig[va]]
        mark=priv/(eid+f'_fold{i}.joblib');r=cached(a,mark)
        if r is None:
            check(a);start=time.monotonic();obj=learn(a,X[tr],y[tr],kn[tr],why[tr],k,sv,w,op,36226+i)
            r={'va':va,'score':predict(a,X[va],obj),'seconds':time.monotonic()-start}
            save(a,mark,r);del obj;gc.collect()
        need(np.array_equal(va,r['va']),'fold index changed')
        probs[va]=r['score'];log('FOLD',eid,i,len(tr),len(va),round(r['seconds'],1))
    need(np.isfinite(probs[elig]).all(),'incomplete OOF')
    modelp=priv/(eid+'_model.joblib');model=cached(a,modelp)
    if model is None:
        check(a);model={'model':learn(a,X[elig],y[elig],kn[elig],why[elig],k,sv,w,op,36226),'cols':cols,'experiment':list(spec)}
        save(a,modelp,model)
    need(model['cols']==cols and model['experiment']==list(spec),'model provenance')
    del X,t,y,kn,why;gc.collect();score={};i=0
    for z in f.GATE:
        n=len(can[z]);score[z]=probs[i:i+n];i+=n
    need(i==len(probs),'OOF index')
    for z in f.CAL:
        sel=pd.notna(refs[z][name]);p0=np.full(len(can[z]),np.nan)
        if sel.any():p0[sel]=predict(a,Xz[z][sel],model['model'])
        score[z]=p0
    out={'scores':score,'model_sha256':sha(modelp),'model':str(modelp),'features':len(cols),'eligible_gate':int(elig.sum())}
    save(a,p,out);return out
def attach(rr,can,scores):
    for z,t in rr.items():
        j=align(t,can[z]);p=np.empty(len(t),float);p[j]=scores[z];t['p_NEW']=p
    return rr
def delta(c,base,ref):
    m,br,ok,conf=base
    d=c.cat.astype(np.int8).copy()
    d[m|conf]=0
    conflict=m & pd.notna(br) & pd.notna(ref) & ~same_ref(br,ref)
    # A new, different candidate must retract an existing accepted match.
    bascat=np.column_stack([ok&c.kn,c.kn&~ok,~c.kn,c.nat,c.masked]).astype(np.int8)
    d[conflict]=-bascat[conflict]
    return d,c.counts(m,ok)
class Prefix:
    def __init__(self,c,p,eligible,cat,offset):
        self.c=c;self.p=np.asarray(p,float);self.cat=cat;self.offset=offset
        ii=np.flatnonzero(eligible&np.isfinite(self.p)&(self.p>=CUT[0]))
        self.ix=ii[np.argsort(-self.p[ii],kind='stable')]
    def grid(self,base):
        ii=self.ix[base[self.ix]];n=np.searchsorted(-self.p[ii],-CUT,side='right')
        co=np.vstack([np.zeros((1,5),np.int64),np.cumsum(self.cat[ii],axis=0,dtype=np.int64)])[n]+self.offset
        return self.c.reduce(co)
def actual_union(c,base,m,ref,correct):
    bm,br,bok,bc=base;conf=bm&m&~same_ref(br,ref)
    take=m&~bm&~bc;accept=(bm|take)&~conf
    good=np.where(take,correct,bok)
    return c.detail(accept,good),int(conf.sum())
def evaluate(a,name,sid,rr,can,base):
    # Canonical alignment for all base policy comparisons.
    tt={z:t.iloc[align(t,can[z])].reset_index(drop=True) for z,t in rr.items()}
    cs={z:h.Counter(t) for z,t in tt.items()}
    ds={z:delta(cs[z],base[z],t.best_ref.to_numpy()) for z,t in tt.items()}
    rules=RULES+('VOTE3',) if name.endswith('_ENS') else RULES
    rules+=('SVD0.7','SVD0.9','SVD0.97')
    seeds={r:{z:f.mask_rule(t,h.policy(name,'NEW',r,0,0,0,0)) for z,t in tt.items()} for r in rules}
    pref={}
    for mode in ('SINGLE','COMPLEMENT'):
        pref[mode]={z:Prefix(cs[z],t.p_NEW,seeds['ALL'][z],cs[z].cat if mode=='SINGLE' else ds[z][0],
                  np.zeros(5,np.int64) if mode=='SINGLE' else ds[z][1]) for z,t in tt.items()}
    best={};n=0;passed={'SINGLE':0,'COMPLEMENT':0}
    for rule,pair,margin,vote in itertools.product(rules,PAIRS,MARGINS,VOTES):
        masks={z:seeds[rule][z]&(t.score.to_numpy()>=pair)&(t.margin.to_numpy()>=margin)&(t.votes.to_numpy()>=vote) for z,t in tt.items()}
        for mode in pref:
            out={z:pref[mode][z].grid(masks[z]) for z in ZS}
            ok=np.logical_and.reduce([m[0] for m in out.values()]);quality=np.minimum.reduce([m[1] for m in out.values()])
            err=np.sum([m[3] for m in out.values()],axis=0);mn=np.minimum.reduce([m[2] for m in out.values()]);late=out['LATE_CAL'][2]
            n+=len(CUT);passed[mode]+=int(ok.sum())
            for label,ix in [('strict',np.lexsort((-err,mn,quality,np.where(ok,late,quality),ok))[-1]),
                             ('zero',np.lexsort((late,mn,ok,err==0))[-1])]:
                i=int(ix);key=(bool(ok[i]),int(late[i]),float(quality[i]),int(mn[i]),-int(err[i])) if ok[i] else (False,float(quality[i]),int(late[i]),int(mn[i]),-int(err[i]))
                if label=='zero':key=(int(err[i])==0,)+key
                branch=(mode,label)
                if branch not in best or key>best[branch][0]:
                    p=h.policy(name,'NEW',rule,pair,margin,vote,CUT[i]);p['experiment']=sid
                    best[branch]=(key,p)
    rows=[]
    for (mode,label),(_,p) in best.items():
        per={};conf=0
        for z,t in tt.items():
            m=h.mask(t,p)
            if mode=='SINGLE':per[z]=cs[z].detail(m)
            else:
                per[z],nconf=actual_union(cs[z],base[z],m,t.best_ref.to_numpy(),t.top_correct.to_numpy(bool));conf+=nconf
        rows.append({'type':mode,'criterion':label,'policy':p,'metrics':per,'pass':all(x['pass'] for x in per.values()),'conflicts_rejected':conf})
    return {'rows':rows,'thresholds':n,'passed_grid':passed}
def rowkey(r):
    m=r['metrics'];late=m['LATE_CAL']['correct'];q=e.qmetric(m)
    return (r['pass'],late if r['pass'] else q,min(x['correct'] for x in m.values()),-sum(x['accepted']-x['correct'] for x in m.values()))
def report(a,results,phase):
    baseline={'type':'V4H_FROZEN','criterion':'baseline',**a.base}
    rows=[baseline]+[r for s in results for r in s['rows']]
    rows.sort(key=rowkey,reverse=True);ts=[]
    for r in rows:
        m=r['metrics'];lc=m['LATE_CAL']
        ts.append({'type':r['type'],'criterion':r['criterion'],'pass_dev':r['pass'],'late_correct':lc['correct'],
            'late_recall':lc['recall_known'],'late_errors':lc['accepted']-lc['correct'],
            'all_errors':sum(x['accepted']-x['correct'] for x in m.values()),'min_group_ci95':min(x['group_ci95_lower'] for x in m.values()),
            'min_ppv05':min(x['shift']['ppv']['0.05'] for x in m.values()),'policy_json':json.dumps(r['policy'],sort_keys=True),
            'metrics_json':json.dumps(m,sort_keys=True)})
    b.save_tsv(a.output/'experimentos.tsv',ts)
    b.save_tsv(a.output/'grade.tsv',[{'experiment':s['experiment'],'features':s['features'],'seconds':s['seconds'],
        'thresholds':s['thresholds'],'pass_single':s['passed_grid']['SINGLE'],'pass_complement':s['passed_grid']['COMPLEMENT']} for s in results])
    win=rows[0];late=win['metrics']['LATE_CAL']['correct'];base=baseline['metrics']['LATE_CAL']['correct']
    e.atomic(a.output/'status.json',{'status':phase,'experiments_complete':len(results),'experiments_planned':len(EXPS),
        'thresholds':sum(s['thresholds'] for s in results),'winner':win,'v4h_baseline':baseline,'late_increment':late-base,
        'late_relative_gain':late/max(1,base)-1,'production_assignments':0,'test_consumed':False,
        'independent_test_required':True,'reserved_target_only_opened':False,'elapsed_minutes':round((time.monotonic()-a.start)/60,2),
        'warning':'Development only; no fresh test. PPV standardization is point estimate, not confidence bound.'})
    log('STATUS',phase,len(results),'late_correct',late,'increment',late-base)
def selftest():
    rng=np.random.default_rng(41);n=1600;kn=rng.random(n)>.4;good=kn&(rng.random(n)>.25)
    t=pd.DataFrame({'eid':[f'e{i}' for i in range(n)],'truth':[f't{i}' for i in range(n)],'known':kn,'top_correct':good,
                    'unknown_reason':np.where(kn,'KNOWN','NATURAL')})
    c=h.Counter(t);m=rng.random(n)>.6;ok=kn&(rng.random(n)>.2);r=np.array([f'r{i}' for i in range(n)],object)
    br=r.copy();br[::2]='alternate';base=(m,br,ok,np.zeros(n,bool));d,off=delta(c,base,r)
    p=rng.random(n);s=rng.random(n)>.2;pr=Prefix(c,p,np.ones(n,bool),d,off);grid=pr.grid(s)
    for j in (0,len(CUT)//2,len(CUT)-1):
        met,_=actual_union(c,base,s&(p>=CUT[j]),r,good);need(int(grid[2][j])==met['correct'] and int(grid[3][j])==met['accepted']-met['correct'],'delta exact')
    a=SimpleNamespace(ml_threads=2,trees=25);X=rng.normal(size=(n,30)).astype(np.float32)
    X[::5,0]=np.nan
    obj=learn(a,X,good.astype(np.int8),kn,t.unknown_reason.to_numpy(),'ET',True,24,False,42)
    need(np.isfinite(predict(a,X,obj)).all(),'SVD tree')
    log('SELFTEST_OK V4J: exact incremental counts, conflict rejection, SVD/tree')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    root=Path('/dados/abertos/suslabx/state/identity')
    ap.add_argument('--v4g',type=Path,default=root/'pid_v4g_20261222');ap.add_argument('--v4h',type=Path,default=root/'pid_v4h_20261223')
    ap.add_argument('--output',type=Path);ap.add_argument('--budget-min',type=int,default=240)
    ap.add_argument('--ml-threads',type=int,default=8);ap.add_argument('--trees',type=int,default=280);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify();need(sha(f.__file__)==h.F_PIN and sha(g.__file__)==h.G_PIN and sha(h.__file__)==H_PIN,'upstream pin')
    if a.self_test:selftest();return
    need(a.output and a.output.resolve() not in (a.v4g.resolve(),a.v4h.resolve()) and 1<=a.ml_threads<=16 and 100<=a.trees<=500 and a.budget_min>=15,'args')
    a.start=time.monotonic();a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700);(a.output/'private').mkdir(exist_ok=True,mode=0o700)
    with (a.v4g/'.lock').open('rb') as lg,(a.v4h/'.lock').open('rb') as lh,(a.output/'.lock').open('a') as lo:
        fcntl.flock(lg,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lh,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lo,fcntl.LOCK_EX|fcntl.LOCK_NB)
        a.gsha=sha(a.v4g/'manifest.json');hm=e.loadj(a.v4h/'manifest.json');hs=e.loadj(a.v4h/'status.json')
        need(hm['code']==H_PIN and hm['v4g_manifest']==a.gsha and hm['v4g_status']==sha(a.v4g/'status.json'),'baseline provenance')
        need(hs['status']=='V4H_COMPLETE' and hs['winner']['pass'] and hs['production_assignments']==0,'V4H not eligible')
        a.base=hs['winner'];a.hh=SimpleNamespace(output=a.v4h,msha=sha(a.v4h/'manifest.json'))
        # Immutable parent cache provenance, reproducible exact feature/model configuration.
        fp={'code':sha(__file__),'v4g':a.gsha,'v4h':a.hh.msha,'v4h_status':sha(a.v4h/'status.json'),
            'ml_threads':a.ml_threads,'trees':a.trees,'experiments':[list(x) for x in EXPS],
            'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==fp,'manifest changed; new run required')
        else:e.atomic(p,fp)
        a.msha=sha(p);a.votes=h.votes(a.hh)
        old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
        results=[]
        done=[]
        for spec in EXPS:
            mark=a.output/'private'/(exp_id(spec)+'_result.json')
            if mark.exists():
                r=e.loadj(mark);need(r['manifest']==a.msha,'result checkpoint');done.append(r)
        report(a,done,'V4J_PREPARE')
        can,base,cross,labels,refs=prepare(a)
        for spec in EXPS:
            sid=exp_id(spec);mark=a.output/'private'/(sid+'_result.json')
            try:
                if mark.exists():
                    r=e.loadj(mark);need(r['manifest']==a.msha,'result checkpoint')
                else:
                    check(a);start=time.monotonic();obj=fit_experiment(a,spec,can,cross,labels,refs)
                    rr=attach(get_compact(a,spec[0]),can,obj['scores'])
                    r={'manifest':a.msha,'experiment':sid,'features':obj['features'],'model_sha256':obj['model_sha256'],
                       **evaluate(a,spec[0],sid,rr,can,base),'seconds':round(time.monotonic()-start,2)}
                    e.atomic(mark,r);del rr,obj;gc.collect()
                results.append(r);report(a,results,'V4J_RUNNING')
            except BudgetStop:
                log('BUDGET_STOP',sid);break
        report(a,results,'V4J_COMPLETE' if len(results)==len(EXPS) else 'V4J_BUDGET_STOP')
if __name__=='__main__':main()
