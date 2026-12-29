#!/usr/bin/env python3
"""V4K: incremental DEV-only selective matching, SP AM, frozen V4J.
All inherited hard constraints, plus zero observed unknown matches and no loss in any
of the six development scenarios. No reserve, target inference or PID writes.
Reuse existing predictions first; fit compact HGB ablations only afterwards.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,contextlib,fcntl,gc,hashlib,itertools,json,math,resource,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from threadpoolctl import threadpool_limits
import suslabx_pid_v4j_complemento as j

h=j.h;g=j.g;f=j.f;e=j.e;b=j.b;need=j.need;sha=j.sha;log=j.log
J_PIN='247bedd5b968ad86a6b018068683bbe6f2b1d2a9bc3b874b64f3283fba5eec81'
ZS=j.ZS
PRIORS=(.01,.02,.05,.1,.2)
# Screen complementary routes, not refit expensive ET/RF redundantly.
CACHE_GATES=[(n,k) for n in h.CONFIGS for k in ('RF','HGB','OPEN','MIN')]
# HGB leaf/iteration profiles; the last item is the SVD dimension (0 = raw).
NEW=[
 ('SVD_ALL_RF','FAST','CROSS',False,48,False,0),
 ('SVD_ALL_HGB','FAST','CROSS',False,24,False,0),
 ('SVD_ALL_RF','FAST','CROSS',False,12,False,0),
 ('SVD_ALL_HGB','FAST','CROSS',False,48,True,32),
 ('SVD_ALL_RF','FAST','CROSS',False,48,True,32),
 ('RAW_ALL_RF','FAST','CROSS',False,24,False,0),
 ('SVD_ALL_ENS','WIDE','CROSS',False,24,False,0),
 ('SVD_ALL_RF','FAST','FULL',False,24,False,0),
 ('SVD_ALL_HGB','FAST','FULL',False,48,False,64),
 ('SVD_ALL_RF','WIDE','CROSS',False,48,False,128),
]
# Encode configuration in kind so inherited five-fold fitter checkpoints
# remain unambiguous; no change to its feature inclusion or fitting roles.
def encoded(x):
    n,k,v,sv,w,op,dim=x
    return n,k+'D'+str(dim),v,sv,w,op
SPECS=[encoded(x) for x in NEW]
def kid(x):
    n,k,v,sv,w,op=x
    return n+'__K_'+k+'_'+v+'_W'+str(w)+('_OPEN' if op else '_BIN')
def learn(a,X,y,kn,why,k,sv,w,op,seed):
    profile,dim=k.split('D');dim=int(dim)
    need(len(np.unique(y))==2 and len(np.unique(kn))==2 and len(np.unique(y[kn]))==2,'fit classes')
    with threadpool_limits(limits=a.ml_threads):
        tr=h.fit_transform(X,dim) if dim else None
        xx=h.transform(X,tr) if tr is not None else h.numeric(X)[0]
        weights=np.where(kn,1.,np.where(why=='NATURAL',float(w),float(w)/2))
        def model(s):
            return HistGradientBoostingClassifier(max_iter=130 if profile=='FAST' else 210,
                learning_rate=.075 if profile=='FAST' else .055,max_leaf_nodes=31 if profile=='FAST' else 63,
                min_samples_leaf=45 if profile=='FAST' else 60,l2_regularization=6,
                early_stopping=False,random_state=s)
        first=model(seed)
        if op:
            first.fit(xx,kn.astype(np.int8),sample_weight=weights)
            second=model(seed+1).fit(xx[kn],y[kn])
        else:first.fit(xx,y,sample_weight=weights);second=None
    return {'transform':tr,'first':first,'second':second}
def select_source(a,n,sid,kind,can,cross,labels,refs,opts=None):
    if kind=='J':
        obj=g.cached(a.jj,a.v4j/'private'/(sid+'.joblib'))
        need(obj is not None,'missing J score '+sid)
        return j.attach(j.get_compact(a,n),can,obj['scores']),obj.get('features',0),obj['model_sha256']
    if kind=='H':
        return j.get_compact(a,n),0,''
    if kind=='K':
        with patch.object(j,'learn',learn),patch.object(j,'exp_id',kid):
            obj=j.fit_experiment(a,opts,can,cross,labels,refs)
        return j.attach(j.get_compact(a,n),can,obj['scores']),obj['features'],obj['model_sha256']
    raise ValueError(kind)
def aligned(rr,can):
    return {z:t.iloc[j.align(t,can[z])].reset_index(drop=True) for z,t in rr.items()}
def extend(old,t,m):
    bm,br,bok,bc=old;ref=t.best_ref.to_numpy();correct=t.top_correct.to_numpy(bool)
    conf=bm&m&~j.same_ref(br,ref)
    take=m&~bm&~bc
    r=br.copy();r[take]=ref[take]
    return (bm|take)&~conf,r,np.where(take,correct,bok),bc|conf
def metrics(can,base):
    return {z:h.Counter(can[z].assign(top_correct=base[z][2])).detail(base[z][0],base[z][2]) for z in ZS}
def allpass(mm):
    return all(m['pass'] and m['shift']['unknown_wrong']==0 for m in mm.values())
def extra(t,s):
    if s=='BASE':return np.ones(len(t),bool)
    if s=='GAP2':return t.top_gap_months.le(2).to_numpy(bool)
    if s=='POOL4':return t.union_n.le(4).to_numpy(bool)
    if s=='GAP3POOL8':return (t.top_gap_months.le(3)&t.union_n.le(8)).to_numpy(bool)
    if s=='DUAL_PRECISE':return (t.dual_top.eq(1)&t.comp_precise.eq(1)).to_numpy(bool)
    raise ValueError(s)
def accept(t,p):
    return h.mask(t,p)&extra(t,p.get('stratum','BASE'))
def apply(can,base,tt,p):
    return {z:extend(base[z],tt[z],accept(tt[z],p)) for z in ZS}
# Economical grid: exact counts on full development cache. Stratified
# evidence offers additional operating points without relaxing hard safety.
CUT=j.CUT
GRID=(('ALL','BASE'),('DUAL','BASE'),('UNIQUE','BASE'),('CLINICAL','BASE'),
      ('STRONG','BASE'),('POOL8','BASE'),('ALL','GAP2'),('ALL','POOL4'),
      ('ALL','GAP3POOL8'),('ALL','DUAL_PRECISE'),('UNIQUE','GAP2'),
      ('CLINICAL','GAP2'),('DUAL','POOL4'))
class RiskPrefix(j.Prefix):
    def grid(self,base):
        ii=self.ix[base[self.ix]]
        n=np.searchsorted(-self.p[ii],-CUT,side='right')
        co=np.vstack([np.zeros((1,5),np.int64),np.cumsum(self.cat[ii],axis=0,dtype=np.int64)])[n]+self.offset
        return (*self.c.reduce(co),co[:,2])
def search(a,n,sid,gate,tt,base,base_mm):
    cs={z:h.Counter(t) for z,t in tt.items()}
    ds={z:j.delta(cs[z],base[z],t.best_ref.to_numpy()) for z,t in tt.items()}
    pp={z:RiskPrefix(cs[z],t['p_'+gate],f.mask_rule(t,h.policy(n,gate,'ALL',0,0,0,0)),
        ds[z][0],ds[z][1]) for z,t in tt.items()}
    rules=GRID+(('SVD0.7','BASE'),('SVD0.9','BASE')) if n.startswith('SVD') else GRID
    if n.endswith('_ENS'):rules+=(('VOTE3','BASE'),)
    arr={z:(t.score.to_numpy(),t.margin.to_numpy(),t.votes.to_numpy()) for z,t in tt.items()}
    best=None;total=passes=0
    for rule,st in rules:
        seed={z:f.mask_rule(t,h.policy(n,gate,rule,0,0,0,0))&extra(t,st) for z,t in tt.items()}
        for pair,margin,vote in itertools.product((.5,.8,.95),(.02,.10,.30,.55),(0,2,3)):
            grids={z:pp[z].grid(seed[z]&(arr[z][0]>=pair)&(arr[z][1]>=margin)&(arr[z][2]>=vote)) for z in ZS}
            eligible=np.logical_and.reduce([x[0]&(x[5]==0)&(x[2]>=base_mm[z]['correct']) for z,x in grids.items()])
            late=grids['LATE_CAL'][2];gain=late-base_mm['LATE_CAL']['correct']
            eligible &= gain>0
            ii=np.flatnonzero(eligible);total+=len(CUT);passes+=len(ii)
            if not len(ii):continue
            gainall=sum(x[2]-base_mm[z]['correct'] for z,x in grids.items())
            quality=np.minimum.reduce([x[1] for x in grids.values()])
            errors=sum(x[3] for x in grids.values())
            ix=ii[np.lexsort((quality[ii],-errors[ii],gainall[ii],gain[ii]))[-1]]
            key=(int(gain[ix]),int(gainall[ix]),-int(errors[ix]),float(quality[ix]))
            if best is None or key>best[0]:
                p=h.policy(n,gate,rule,pair,margin,vote,CUT[ix]);p.update(experiment=sid,stratum=st)
                best=(key,p)
    if best is None:return None,total,passes
    p=best[1];nextbase=apply(None,base,tt,p)
    # Exact independent implementation of selected threshold, not just grid.
    mm={z:cs[z].detail(nextbase[z][0],nextbase[z][2]) for z in ZS}
    need(allpass(mm),'selected grid fails exact metrics')
    need(all(mm[z]['correct']>=base_mm[z]['correct'] for z in ZS),'regression')
    need(mm['LATE_CAL']['correct']-base_mm['LATE_CAL']['correct']==best[0][0],'grid discrepancy')
    return p,total,passes
def baseline_j(a,can,base,js):
    win=js['winner'];p=win['policy']
    if win['type']=='V4H_FROZEN':out=base
    else:
        need(win['type'] in ('COMPLEMENT','SINGLE'),'J policy type')
        rr,_,_=select_source(a,p['config'],p['experiment'],'J',can,None,None,None)
        tt=aligned(rr,can)
        if win['type']=='COMPLEMENT':out=apply(can,base,tt,p)
        else:out={z:(accept(t,p),t.best_ref.to_numpy(),t.top_correct.to_numpy(bool),np.zeros(len(t),bool)) for z,t in tt.items()}
        del tt,rr
    mm=metrics(can,out)
    need(mm==win['metrics'],'V4J frozen metrics mismatch')
    need(allpass(mm),'V4J baseline not qualified')
    return out,mm
def diag(mm,label):
    rows=[]
    for z,m in mm.items():
        s=m['shift'];nk=s['known_groups'];nu=s['unknown_groups'];r=s['recall_known'];w=s['wrong_known_rate'];q=s['worst_unknown_rate']
        rl=b.wilson(s['known_correct'],nk)[0];wu=b.wilson(s['known_wrong'],nk)[1]
        qu=max([b.wilson(s['unknown_wrong'],nu)[1]]+[v['ci95_upper'] for v in s['unknown_by_reason'].values() if v['groups']>=400])
        def pp(p,r,w,q):
            d=p*(r+w)+(1-p)*q
            return p*r/d if d else 0.
        for pr in PRIORS:
            # Separate Wilson bounds, not a joint 95% confidence interval.
            # Required unknown exposure under optimistic w=0 and fixed r;
            # with a nonzero known-error upper bound it may be larger.
            qmax=pr*r*.01/(.99*(1-pr))
            required=math.ceil(1.959963984540054**2*(1/qmax-1)) if qmax>0 else None
            rows.append(dict(model=label,scenario=z,prior_known=pr,known_groups=nk,unknown_groups=nu,
                known_correct=s['known_correct'],known_wrong=s['known_wrong'],unknown_wrong=s['unknown_wrong'],
                natural_groups=s['unknown_by_reason']['NATURAL']['groups'],masked_groups=s['unknown_by_reason']['MASKED']['groups'],
                recall_known=r,ppv_point=pp(pr,r,w,q),ppv_bound_diagnostic=pp(pr,rl,wu,qu),
                unknown_rate_upper_worst=qu,optimistic_unknown_upper_target=qmax,
                optimistic_zero_error_unknown_groups_required=required))
    return rows
def bottlenecks(a,can,base,refs):
    rows=[];union={z:[np.zeros(len(can[z]),bool) for _ in range(3)] for z in ZS}
    for n in h.CONFIGS:
        ts=aligned(j.get_compact(a,n),can)
        for z,t in ts.items():
            kn=t.known.to_numpy(bool);top=t.top_correct.to_numpy(bool)&kn
            has=t.best_ref.notna().to_numpy()&kn
            hard=f.mask_rule(t,h.policy(n,'NEW','ALL',0,0,0,0))
            uniq=f.mask_rule(t,h.policy(n,'NEW','UNIQUE',0,0,0,0))
            pop=union[z]
            for i,m in enumerate((has,top,top&hard)):pop[i]|=m
            rows.append(dict(config=n,scenario=z,known=int(kn.sum()),has_candidate=int(has.sum()),
                top_correct=int(top.sum()),top_correct_hard_eligible=int((top&hard).sum()),
                top_correct_unique=int((top&uniq).sum()),v4j_correct=int((base[z][0]&base[z][2]).sum())))
        del ts;gc.collect()
    for z,ms in union.items():
        rows.append(dict(config='ANY_VIEW',scenario=z,known=int(can[z].known.sum()),has_candidate=int(ms[0].sum()),
            top_correct=int(ms[1].sum()),top_correct_hard_eligible=int(ms[2].sum()),top_correct_unique='',
            v4j_correct=int((base[z][0]&base[z][2]).sum())))
    b.save_tsv(a.output/'gargalos.tsv',rows)
def report(a,phase,results,chain,bm,mm,planned):
    late=mm['LATE_CAL'];dt=time.monotonic()-a.start;inc=late['correct']-bm['LATE_CAL']['correct']
    b.save_tsv(a.output/'experimentos.tsv',[dict(experiment=r['experiment'],source=r['source'],features=r['features'],
        seconds=r['seconds'],thresholds=r['thresholds'],qualified_improvements=r['passes'],
        added_late=r['added_late'],late_correct=r['late_correct'],late_errors=r['late_errors'],all_errors=r['all_errors'],policy_json=json.dumps(r['policy'],sort_keys=True))
        for r in results])
    b.save_tsv(a.output/'prevalencias.tsv',diag(bm,'V4J')+diag(mm,'V4K'))
    status=dict(status=phase,scope='SP AM RECENT DEV',experiments_complete=len(results),experiments_planned=planned,
        elapsed_minutes=round(dt/60,2),peak_rss_gib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/2**20,3),
        production_assignments=0,test_consumed=False,independent_test_required=True,
        winner=dict(type='V4J_PLUS_V4K',pass_dev=allpass(mm),metrics=mm,policy_chain=chain),
        v4j_baseline=bm,v4j_winner_policy=a.v4j_winner_policy,late_increment=inc,late_relative_gain=late['correct']/max(1,bm['LATE_CAL']['correct'])-1,
        thresholds=sum(r['thresholds'] for r in results),
        warning='All results exploratory on reused DEV scenarios. Zero observed unknown matches is not zero population risk. PPV bound is diagnostic, not joint 95% CI. No PID release.')
    e.atomic(a.output/'status.json',status)
    log('STATUS',phase,len(results),'/',planned,'LATE_CAL',late['correct'],'gain',inc,'minutes',round(dt/60,1))
def selftest():
    rng=np.random.default_rng(84);n=3000
    kn=np.arange(n)<2300;good=kn.copy()
    t=pd.DataFrame(dict(eid=[f'e{i}' for i in range(n)],truth=[f't{i}' for i in range(n)],known=kn,
         top_correct=good,unknown_reason=np.where(kn,'KNOWN','NATURAL'),best_ref=[f'r{i}' for i in range(n)]))
    c=h.Counter(t);m=np.arange(n)<800;r=t.best_ref.to_numpy().copy();base=(m,r,good,np.zeros(n,bool))
    p=np.where(kn,.9999,.1);r[3]='different';t.loc[3,'best_ref']='third';t.loc[3,'top_correct']=False
    c=h.Counter(t);new=(p>=.999)&(np.arange(n)<1700)
    out=extend(base,t,new);met=c.detail(out[0],out[2]);need(met['correct']==1699 and out[3][3],'conflict reject')
    out2=extend(out,t,new);need(not out2[0][3],'conflict never reinstated')
    q=c.detail(base[0],base[2]);need(allpass({'z':q}),'synthetic precision')
    # Verify exact prefix counts for complements, including conflicting IDs.
    d,off=j.delta(c,base,t.best_ref.to_numpy())
    pr=j.Prefix(c,p,np.ones(n,bool),d,off);gg=pr.grid(np.arange(n)<1700)
    ix=np.flatnonzero(CUT==.9999)[0]
    need(gg[2][ix]==met['correct'] and gg[3][ix]==0,'prefix delta')
    for k in ('FASTD0','FASTD32'):
        X=rng.normal(size=(n,40)).astype('float32');y=kn&(rng.random(n)>.2);X[::7,0]=np.nan
        a=SimpleNamespace(ml_threads=2)
        o=learn(a,X,y.astype('int8'),kn,t.unknown_reason.to_numpy(),k,False,24,True,84)
        need(np.isfinite(j.predict(a,X,o)).all(),'HGB predict')
        if k.endswith('32'):need(h.transform(X,o['transform']).shape[1]==72,'SVD retains raw features')
    d=diag({z:q for z in ZS},'synthetic')
    need(len(d)==len(ZS)*len(PRIORS) and all(x['ppv_point']==1 and x['ppv_bound_diagnostic']<=1 for x in d),'prior audit')
    log('SELFTEST_OK V4K: exact complement, permanent conflicts, HGB raw/SVD, low-prevalence risk')
def main():
    root=Path('/dados/abertos/suslabx/state/identity')
    ap=argparse.ArgumentParser(description=__doc__)
    for v,dt in [('g','20261222'),('h','20261223'),('j','20261223')]:
        ap.add_argument('--v4'+v,type=Path,default=root/f'pid_v4{v}_{dt}')
    ap.add_argument('--output',type=Path,default=root/'pid_v4k_20261223')
    ap.add_argument('--budget-min',type=int,default=180);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(f.__file__)==h.F_PIN and sha(g.__file__)==h.G_PIN and sha(h.__file__)==j.H_PIN and sha(j.__file__)==J_PIN,'upstream code pin')
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:selftest();return
    parents=[a.v4g.resolve(),a.v4h.resolve(),a.v4j.resolve()]
    need(1<=a.ml_threads<=10 and a.budget_min>=15 and all(not a.output.resolve().is_relative_to(x) and not x.is_relative_to(a.output.resolve()) for x in parents),'arguments')
    a.start=time.monotonic();a.output.mkdir(mode=0o700,parents=True,exist_ok=True);a.p=a.output/'private';a.p.mkdir(mode=0o700,exist_ok=True)
    os.chmod(a.output,0o700);os.chmod(a.p,0o700)
    with contextlib.ExitStack() as stack:
        for src in (a.v4g,a.v4h,a.v4j,a.output):
            fd=stack.enter_context((src/'.lock').open('a' if src==a.output else 'rb'))
            fcntl.flock(fd,(fcntl.LOCK_EX if src==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        a.gsha=sha(a.v4g/'manifest.json');hm=e.loadj(a.v4h/'manifest.json');hs=e.loadj(a.v4h/'status.json')
        hsha=sha(a.v4h/'manifest.json');jm=e.loadj(a.v4j/'manifest.json');js=e.loadj(a.v4j/'status.json')
        a.hh=SimpleNamespace(output=a.v4h,msha=hsha);a.jj=SimpleNamespace(msha=sha(a.v4j/'manifest.json'))
        need(hm['code']==j.H_PIN and hm['v4g_manifest']==a.gsha and hm['v4g_status']==sha(a.v4g/'status.json'),'H provenance')
        need(jm['code']==J_PIN and jm['v4g']==a.gsha and jm['v4h']==hsha and jm['v4h_status']==sha(a.v4h/'status.json'),'J provenance')
        need(hs['status']=='V4H_COMPLETE' and js['status'] in ('V4J_COMPLETE','V4J_BUDGET_STOP') and js['winner']['pass'] and js['production_assignments']==0 and not js['test_consumed'],'baseline not finalized DEV')
        need((a.v4h/'private'/'votes.json').is_file(),'parent votes cache required')
        a.base=hs['winner'];a.votes=h.votes(a.hh);a.v4j_winner_policy=js['winner']['policy']
        jobs=[]
        for spec in j.EXPS:
            sid=j.exp_id(spec);p=a.v4j/'private'/(sid+'.joblib')
            if p.with_suffix('.json').is_file():jobs.append((spec[0],sid,'J','NEW',None))
        # Focus ranker cached gates first, then remaining viewpoints.
        cachejobs=[(n,'H_'+n+'_'+k,'H',k,None) for n,k in CACHE_GATES]
        newjobs=[(x[0],kid(x),'K','NEW',x) for x in SPECS]
        jobs += cachejobs[:8]+newjobs[:5]+cachejobs[8:16]+newjobs[5:8]+cachejobs[16:]+newjobs[8:]
        fp=dict(code=sha(__file__),v4g=a.gsha,v4h=hsha,v4j=a.jj.msha,
            v4j_status=sha(a.v4j/'status.json'),jobs=json.loads(json.dumps(jobs)),ml_threads=a.ml_threads,
            numpy=np.__version__,pandas=pd.__version__,sklearn=__import__('sklearn').__version__)
        mf=a.output/'manifest.json'
        if mf.exists():need(e.loadj(mf)==fp,'manifest changed; new output required')
        else:e.atomic(mf,fp)
        a.msha=sha(mf)
        can,base,cross,labels,refs=j.prepare(a)
        base,bm=baseline_j(a,can,base,js);mm=bm;results=[];chain=[]
        report(a,'V4K_PREPARED',results,chain,bm,mm,len(jobs))
        bottlenecks(a,can,base,refs)
        stopped=False
        for n,sid,kind,gate,opts in jobs:
            mark=a.p/(sid+'_decision.json')
            try:
                if not mark.exists():j.check(a)
                start=time.monotonic()
                rr,nfeat,modelsha=select_source(a,n,sid,kind,can,cross,labels,refs,opts)
                tt=aligned(rr,can);del rr
                sig=hashlib.sha256(json.dumps(chain,sort_keys=True).encode()).hexdigest()
                if mark.exists():
                    r=e.loadj(mark);need(r['manifest']==a.msha and r['parent_chain']==sig,'checkpoint divergence')
                    need(r['model_sha256']==modelsha,'model checkpoint')
                else:
                    p,thresholds,passes=search(a,n,sid,gate,tt,base,mm)
                    r=dict(manifest=a.msha,parent_chain=sig,experiment=sid,source=kind,features=nfeat,
                           model_sha256=modelsha,thresholds=thresholds,passes=passes,policy=p)
                    r['seconds']=round(time.monotonic()-start,2)
                oldlate=mm['LATE_CAL']['correct']
                if r['policy'] is not None:
                    base=apply(can,base,tt,r['policy']);nextmm=metrics(can,base)
                    need(allpass(nextmm) and all(nextmm[z]['correct']>=mm[z]['correct'] for z in ZS)
                         and nextmm['LATE_CAL']['correct']>oldlate,'checkpoint policy fails')
                    chain.append(r['policy']);mm=nextmm
                r['late_correct']=mm['LATE_CAL']['correct'];r['added_late']=r['late_correct']-oldlate
                r['late_errors']=mm['LATE_CAL']['accepted']-mm['LATE_CAL']['correct'];r['all_errors']=sum(m['accepted']-m['correct'] for m in mm.values())
                e.atomic(mark,r);results.append(r)
                del tt;gc.collect()
                report(a,'V4K_RUNNING',results,chain,bm,mm,len(jobs))
            except j.BudgetStop:
                stopped=True;log('BUDGET_STOP',sid);break
        report(a,'V4K_BUDGET_STOP' if stopped else 'V4K_COMPLETE',results,chain,bm,mm,len(jobs))
if __name__=='__main__':main()
