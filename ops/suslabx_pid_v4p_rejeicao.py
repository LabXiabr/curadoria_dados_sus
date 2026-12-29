#!/usr/bin/env python3
"""V4P GO DEV: rich pair ranking + disjoint OOF open-set gate + pooled policy.
Only cached V4O/V4N development blocks. No reserve scoring, no production.
Silver is a nested diagnostic frontier, never a PID assignment.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[_k]='1'
import argparse,contextlib,fcntl,gc,hashlib,json,math,time
from pathlib import Path
import numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,RandomForestClassifier,ExtraTreesClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import make_pipeline
from threadpoolctl import threadpool_limits
import suslabx_pid_v4o_pcdt as o
n=o.n;m=n.m;g=n.g;b=n.b;d=n.d;e=n.e;need=n.need;sha=n.sha;log=n.log
O_PIN='aec0a5f218a2b9748b15d1de0b72f410ef1e71fb2965031c02979b449032b5d8'
RANKS=('COMPACT_HGB','RICH_HGB','RICH_RF','RICH_ET','PCDT_HGB')
VIEWS=RANKS+('ENSEMBLE',)
GATES=('PAIR','HGB','LOGIT')
# Derived numeric columns only; no token, authorization, diagnosis code or truth as feature.
PROXY=('overlap_pc','target_pc_n','anchor_pc_n')
CUTS=np.unique(np.r_[np.linspace(.01,.99,60),.995,.998,.999,.9995,.9999,.99999,1.])
MARGINS=(0.0,.01,.05,.1,.2,.35,.5)
RULES=('ALL','VOTE3','VOTE5','CEP','CLINICAL','POOL8','BIRTH_EXACT')
def check_block(path,manifest=None):
    c=e.loadj(path/'done.json')
    if manifest is not None:need(c['fingerprint']['manifest']==manifest,'O block manifest')
    b.verify(c['fingerprint']['sources'])
    if manifest is not None:
        for name in ('pairs','targets'):need(b.stat(path/(name+'.parquet'))==c[name],'O cache changed')
    else:
        for name,x in c['files'].items():need(b.stat(path/name)[1:]==x,'original cached block changed')
    return c
def blocks(a):
    ret=[];om=sha(a.v4o/'manifest.json')
    for root,split in [(a.v4o/'private'/'train','HIST'),(a.v4o/'private'/'audit','AUDIT')]:
        for x in sorted(root.iterdir()):
            if not x.is_dir():continue
            pc=x/'pcdt' if split=='HIST' else x
            if not (pc/'done.json').exists():continue
            src=x if split=='HIST' else a.v4n/'private'/'blocks'/x.name
            c=check_block(pc,om);q=check_block(src/'v4');v=check_block(src/'v3')
            ret.append((split,x.name,pc/'pairs.parquet',pc/'targets.parquet',src/'v4'/'features.parquet',src/'v3'/'pairs.parquet',q['features']))
    need({x[0] for x in ret}=={'HIST','AUDIT'},'need both cached splits')
    return ret
def load(a,bs):
    db=g.connect(a,a.output/'spill');out={};cols=None
    try:
        for split in ('HIST','AUDIT'):
            pp=[];tt=[]
            for phase,name,p,t,f,v,features in bs:
                if phase!=split:continue
                rich=['r_'+x for x in features]+['v3_present']+['v_'+x for x in d.EXTRA]
                need(len(set(rich))==len(rich) and not set(rich)&set(o.BASE_FEATS),'numeric feature names')
                need(cols is None or cols==rich,'raw feature schema changed');cols=rich
                xs=','.join('p.'+x for x in list(dict.fromkeys(o.BASE_FEATS+list(PROXY))))
                fs=','.join('cast(f.'+x+' AS DOUBLE) r_'+x for x in features)
                vs=','.join('coalesce(try_cast(v.'+x+' AS DOUBLE),-1.) v_'+x for x in d.EXTRA)
                x=db.execute(f"""SELECT p.eid,p.ref,p.y,{xs},{fs},(v.ref IS NOT NULL)::INTEGER v3_present,{vs},
                    f.y raw_y,v.y v3_y
                    FROM {b.pq([p])} p JOIN {b.pq([f])} f ON p.eid=f.eid AND p.ref=f.ref
                    LEFT JOIN {b.pq([v])} v ON p.eid=v.eid AND p.ref=v.ref WHERE p.base=1""").fetchdf()
                y=db.execute('SELECT * FROM '+b.pq([t])).fetchdf()
                expected=db.execute('SELECT count(*) FROM '+b.pq([p])+' WHERE base=1').fetchone()[0]
                need(len(x)==expected and not x.duplicated(['eid','ref']).any(),'candidate grain')
                need(x.y.eq(x.raw_y).all() and x.loc[x.v3_y.notna(),'y'].eq(x.loc[x.v3_y.notna(),'v3_y']).all(),'pair truth mismatch')
                x.drop(columns=['raw_y','v3_y'],inplace=True)
                need(y.truth.is_unique and y.eid.is_unique,'target grain')
                ti=y.set_index('eid')
                need(x.y.eq((x.ref.eq(x.eid.map(ti.truth))&x.eid.map(ti.known).fillna(False)).astype(int)).all(),'truth check')
                x['gid']=name+':'+x.eid;y['gid']=name+':'+y.eid;y['scenario']=name.split('_M')[0]
                x['pool']=x.groupby('gid',sort=False).gid.transform('size')
                x.drop(columns=['eid'],inplace=True);x['y']=x.y.astype(np.int8)
                num=list(dict.fromkeys(o.BASE_FEATS+list(PROXY)+rich));x[num]=x[num].astype(np.float32)
                pp.append(x);tt.append(y)
                log('CACHE_LOAD',split,name,len(y),len(x))
            p=pd.concat(pp,ignore_index=True);t=pd.concat(tt,ignore_index=True)
            need(t.gid.is_unique and t.truth.is_unique,'unique group per split')
            t['fold']=t.truth.map(lambda x:int(hashlib.sha256(('v4p_group:'+x).encode()).hexdigest()[:12],16)%5).astype(np.int8)
            p['fold']=p.gid.map(t.set_index('gid').fold).astype(np.int8)
            out[split]=(p,t)
        need(not set(out['HIST'][1].truth)&set(out['AUDIT'][1].truth),'HIST/AUDIT group overlap')
    finally:db.close()
    return out,cols
def numeric(p,cols):return np.nan_to_num(p[cols].to_numpy(np.float32),nan=-1.,posinf=-1.,neginf=-1.)
def train_sample(p,negatives=16):
    pos=p[p.y.eq(1)];neg=p[p.y.eq(0)].copy()
    neg['_hard']=neg[['base_rank','cep_rank']].min(axis=1)
    neg=neg.sort_values(['gid','_hard','bg','ref'],kind='stable').groupby('gid',sort=False).head(negatives).drop(columns='_hard')
    q=pd.concat([pos,neg],ignore_index=True)
    y=q.y.to_numpy(np.int8);w=np.where(y==1,1.,3./np.maximum(1,(1-q.y).groupby(q.gid).transform('sum').to_numpy()))
    return q,y,w
def rank_models(a,p,rich,seed):
    q,y,w=train_sample(p,a.negatives);need(y.sum()>100 and (y==0).sum()>100,'ranker labels')
    compact=list(o.BASE_FEATS);full=compact+rich;models={}
    for label,cols in [('COMPACT_HGB',compact),('RICH_HGB',full),('RICH_RF',full),('RICH_ET',full),('PCDT_HGB',full+list(PROXY))]:
        if label.endswith('HGB'):
            mdl=HistGradientBoostingClassifier(max_iter=240,max_leaf_nodes=47,min_samples_leaf=25,l2_regularization=4,learning_rate=.065,random_state=seed)
        elif label.endswith('RF'):
            mdl=RandomForestClassifier(n_estimators=180,max_depth=22,min_samples_leaf=4,max_features=.7,n_jobs=a.ml_threads,random_state=seed)
        else:
            mdl=ExtraTreesClassifier(n_estimators=180,max_depth=24,min_samples_leaf=4,max_features=.8,n_jobs=a.ml_threads,random_state=seed)
        with threadpool_limits(limits=a.ml_threads):mdl.fit(numeric(q,cols),y,sample_weight=w)
        models[label]=(cols,mdl);log('RANK_FIT',seed,label,len(q),len(cols))
    return models
def rank_predict(a,p,models):
    out={}
    for label,(cols,mdl) in models.items():
        with threadpool_limits(limits=a.ml_threads):out[label]=mdl.predict_proba(numeric(p,cols))[:,1].astype(np.float32) if len(p) else np.empty(0,np.float32)
    out['ENSEMBLE']=np.mean(np.stack(list(out.values())),axis=0)
    return out
def best_rows(p,s):
    x=p[['gid','ref']].copy();x['_row']=np.arange(len(x));x['_score']=s
    # Stable tie break, but zero margin is not accepted.
    return x.sort_values(['gid','_score','ref'],ascending=[True,False,True],kind='stable').groupby('gid',sort=False).head(2)
def topframe(p,t,scores,rich,view):
    sel=best_rows(p,scores[view]);sel['_rank']=sel.groupby('gid',sort=False).cumcount()
    first=sel[sel._rank.eq(0)];second=sel[sel._rank.eq(1)].set_index('gid')
    best=p.iloc[first._row.to_numpy()].copy();best['top_ref']=best.ref;best['score']=first._score.to_numpy()
    best['second_score']=best.gid.map(second._score).fillna(0.);best['margin']=best.score-best.second_score
    best['correct']=best.y.astype(bool)
    for col in ('bg','bc','lag','same_med','same_cid','same_reg','same_dose','same_cnes','r_cep_overlap_n','r_cep_rank','r_base_rank'):
        s2=p.iloc[second._row.to_numpy()].set_index('gid')[col] if len(second) else pd.Series(dtype=float)
        best['delta_'+col]=best[col]-best.gid.map(s2).fillna(-1.)
    vote=np.zeros(len(best),np.int8)
    for name in RANKS:
        q=best_rows(p,scores[name]).drop_duplicates('gid').set_index('gid').ref
        agree=best.top_ref.eq(best.gid.map(q)).to_numpy()
        vote+=agree.astype(np.int8);best['agree_'+name]=agree.astype(np.int8)
        best['s_'+name]=scores[name][first._row.to_numpy()]
    best['votes']=vote
    keep=list(dict.fromkeys(o.BASE_FEATS+list(PROXY)+rich+['score','second_score','margin','votes','correct']+
          [x for x in best if x.startswith(('delta_','agree_','s_'))]))
    res=t.merge(best[['gid','top_ref']+keep],on='gid',how='left',validate='one_to_one')
    res['correct']=res.correct.fillna(False).astype(bool)
    res['eligible']=res.score.notna()&res.bg.le(2)&res.lag.between(0,6)&res.margin.gt(1e-9)&res.pool.le(64)&res.old_pool.le(64)&res.old_base_pool.le(64)&res.old_cep_pool.le(64)
    return res,[x for x in keep if x!='correct']
def gate_fit(a,t,cols,seed):
    # Unknowns are explicit negative examples. Do not use known/unknown_reason as model inputs.
    z=t[t.score.notna()];X=numeric(z,cols);y=z.correct.to_numpy(np.int8)
    need(y.sum()>100 and (y==0).sum()>100,'gate labels')
    models={'HGB':HistGradientBoostingClassifier(max_iter=180,max_leaf_nodes=23,min_samples_leaf=35,l2_regularization=8,learning_rate=.05,random_state=seed),
            'LOGIT':make_pipeline(StandardScaler(),LogisticRegression(max_iter=300,random_state=seed,C=.4))}
    for mdl in models.values():
        with threadpool_limits(limits=a.ml_threads):mdl.fit(X,y)
    return models
def gate_scores(a,t,cols,models):
    z=t.score.notna().to_numpy();x=numeric(t.loc[z],cols);r={'PAIR':t.score.to_numpy(float)}
    for name,mdl in models.items():
        s=np.full(len(t),np.nan)
        if z.any():
            with threadpool_limits(limits=a.ml_threads):s[z]=mdl.predict_proba(x)[:,1]
        r[name]=s
    return r
KEEP=['gid','truth','known','unknown_reason','pcdts','scenario','fold','top_ref','correct','eligible','score','margin','votes','pool','bg','same_reg','same_dose','same_cnes','same_med','r_cep_overlap_n']
def fold(a,p,t,q,u,rich,foldno):
    # Three historical rank folds + one gate fold + one policy calibration fold.
    gatefold=(foldno+1)%5
    rp=p[~p.fold.isin([foldno,gatefold])]
    gp=p[p.fold.eq(gatefold)];gt=t[t.fold.eq(gatefold)]
    cp=p[p.fold.eq(foldno)];ct=t[t.fold.eq(foldno)]
    ap=q[q.fold.eq(foldno)];at=u[u.fold.eq(foldno)]
    need(len(gt)>=800 and len(ct)>=800 and len(at)>0,'empty fold')
    models=rank_models(a,rp,rich,foldno+24)
    gs=rank_predict(a,gp,models);cs=rank_predict(a,cp,models);aus=rank_predict(a,ap,models)
    del models;gc.collect()
    ret={}
    for view in VIEWS:
        gframe,cols=topframe(gp,gt,gs,rich,view);cf,c2=topframe(cp,ct,cs,rich,view);af,c3=topframe(ap,at,aus,rich,view)
        need(cols==c2==c3,'gate columns')
        # PCDT membership overlap is a numeric attribute, no clinical codes are fed into classifiers.
        gm=gate_fit(a,gframe,cols,foldno+24)
        sc=gate_scores(a,cf,cols,gm);sa=gate_scores(a,af,cols,gm)
        for tag,z,zz in [('CAL',cf,sc),('AUDIT',af,sa)]:
            w=z[KEEP].copy()
            for name,r in zz.items():w['gate_'+name]=r
            ret[view+'_'+tag]=w
        log('GATE_FIT',foldno,view,len(gframe),len(cf),len(af))
        del gframe,cf,af,gm;gc.collect()
    return ret
def rule(t,name,margin):
    m=t.eligible.to_numpy(bool)&t.margin.ge(margin).to_numpy(bool)
    if name=='VOTE3':m &= t.votes.ge(3).to_numpy(bool)
    elif name=='VOTE5':m &= t.votes.eq(5).to_numpy(bool)
    elif name=='CEP':m &= t.r_cep_overlap_n.gt(0).to_numpy(bool)
    elif name=='CLINICAL':m &= (t.same_reg.eq(1)&t.same_med.eq(1)&t.same_cnes.eq(1)).to_numpy(bool)
    elif name=='POOL8':m &= t.pool.le(8).to_numpy(bool)
    elif name=='BIRTH_EXACT':m &= t.bg.eq(0).to_numpy(bool)
    elif name!='ALL':raise ValueError(name)
    return m
def clean_count(t,s):
    k=t.known.to_numpy(bool);good=t.correct.to_numpy(bool);n=t.unknown_reason.eq('NATURAL').to_numpy(bool)&~k;u=t.unknown_reason.eq('MASKED').to_numpy(bool)&~k
    return np.column_stack([k&good,k&~good,~k,n,u]).astype(np.int64)
def scan(t,gate,rule_name,margin):
    s=t['gate_'+gate].to_numpy(float);idx=np.flatnonzero(rule(t,rule_name,margin)&np.isfinite(s))
    idx=idx[np.argsort(-s[idx],kind='stable')];a=clean_count(t,s)
    cs=np.vstack([np.zeros((1,5),np.int64),np.cumsum(a[idx],axis=0)])
    # Stable common threshold: require nontrivial support and point precision
    # in every historical calibration fold, not just a favorable pooled fold.
    fo=t.fold.to_numpy();fc=np.column_stack([a[:,0]*(fo==k) for k in range(5)]+[(fo==k) for k in range(5)]+[a[:,2]*(fo==k) for k in range(5)])
    fs=np.vstack([np.zeros((1,15),np.int64),np.cumsum(fc[idx],axis=0)])
    # All fixed thresholds plus percentile grid in upper tail, based solely on historical CAL.
    cuts=np.unique(np.r_[CUTS,np.quantile(s[idx],np.linspace(.80,1.,100))]) if len(idx)>0 else CUTS
    ns=np.searchsorted(-s[idx],-cuts,side='right')
    nk=int(t.known.sum());nu=len(t)-nk;nn=int((~t.known&t.unknown_reason.eq('NATURAL')).sum());nm=int((~t.known&t.unknown_reason.eq('MASKED')).sum())
    for cut,ix,counts in zip(cuts,ns,cs[ns]):
        ck,wk,wu,na,ma=map(int,counts);total=ck+wk+wu
        if total==0:continue
        pr=ck/total;lo=o.wilson(ck,total)[0];r=ck/max(1,nk);w=wk/max(1,nk);q=wu/max(1,nu)
        if nn>=400:q=max(q,na/nn)
        if nm>=400:q=max(q,ma/nm)
        den=.05*(r+w)+.95*q;ppv=.05*r/den if den else 0.
        pooled=total>=400 and nk>=400 and nu>=400 and pr>=.995 and lo>=.99 and o.wilson(wu,nu)[1]<=.01 and ppv>=.99
        fk=fs[ix,:5];fn=fs[ix,5:10];fu=fs[ix,10:];min_accept=int(fn.min())
        min_precision=float(np.min(fk/np.maximum(1,fn)))
        stable=min_accept>=50 and min_precision>=.995 and not fu.any()
        passed=pooled and stable
        yield dict(gate=gate,rule=rule_name,margin_min=margin,cut=float(cut),cal_accepted=total,cal_correct=ck,cal_wrong_known=wk,cal_wrong_unknown=wu,cal_precision=pr,cal_ci95_lower=lo,cal_recall=r,cal_ppv_05=ppv,min_cal_fold_accept=min_accept,min_cal_fold_precision=min_precision,cal_fold_stable=bool(stable),pooled_qualifies=bool(pooled),qualifies=bool(passed))
def accept(t,p):
    if p is None:return np.zeros(len(t),bool)
    return rule(t,p['rule'],p['margin_min'])&t['gate_'+p['gate']].ge(p['cut']).to_numpy(bool)
def details(t,a):
    z=o.safe_metric(t,a)
    k=t.known.to_numpy(bool);good=t.correct.to_numpy(bool)
    z['natural_unknown']=int((~k&t.unknown_reason.eq('NATURAL').to_numpy()).sum())
    z['masked_unknown']=int((~k&t.unknown_reason.eq('MASKED').to_numpy()).sum())
    z['wrong_natural']=int((a&~k&t.unknown_reason.eq('NATURAL').to_numpy()).sum())
    z['wrong_masked']=int((a&~k&t.unknown_reason.eq('MASKED').to_numpy()).sum())
    nk=z['known'];nu=z['unknown'];ck=z['correct'];wk=z['wrong_known'];wu=z['wrong_unknown']
    r=ck/max(1,nk);w=wk/max(1,nk);q=wu/max(1,nu)
    rl=o.wilson(ck,nk)[0];wh=o.wilson(wk,nk)[1];qh=o.wilson(wu,nu)[1]
    for group in ('natural','masked'):
        nn=z[group+'_unknown'];err=z['wrong_'+group]
        if nn>=400:q=max(q,err/nn);qh=max(qh,o.wilson(err,nn)[1])
    for pi in (.01,.02,.1,.2):
        den=pi*(r+w)+(1-pi)*q;de2=pi*(rl+wh)+(1-pi)*qh
        z['ppv_'+str(int(pi*100)).zfill(2)]=pi*r/den if den else 0.
        z['ppv_'+str(int(pi*100)).zfill(2)+'_bound_diagnostic']=pi*rl/de2 if de2 else 0.
    return z
def best_policy(t,gate):
    best=None;best_silver={};nscan=0;pooled_only=None
    for rn in RULES:
        for margin in MARGINS:
            for p in scan(t,gate,rn,margin):
                nscan+=1
                if p['pooled_qualifies'] and (pooled_only is None or p['cal_correct']>pooled_only['cal_correct']):pooled_only=p
                if p['qualifies']:
                    # Compare all predeclared rules by historical CAL only.
                    if best is None or (p['cal_correct'],p['cal_ci95_lower'],p['cal_ppv_05'])>(best['cal_correct'],best['cal_ci95_lower'],best['cal_ppv_05']):best=p
                # Descriptive frontier at observed point precision, no production eligibility.
                for pr in (.98,.99,.995,.999):
                    if p['cal_precision']>=pr and p['cal_accepted']>=100 and (pr not in best_silver or p['cal_correct']>best_silver[pr]['cal_correct']):best_silver[pr]=p
    return best,best_silver,nscan,pooled_only
def nested_silver(t,p,target):
    # Same ranker, gate, rule and margin; expansion precision is measured on added links only.
    if p is None:return None
    gbase=accept(t,p);best=None
    for q in scan(t,p['gate'],p['rule'],p['margin_min']):
        if q['cut']>=p['cut']:continue
        a=accept(t,q)&~gbase;z=details(t,a)
        if z['accepted']>=100 and z['precision']>=target and (best is None or z['correct']>best[1]['correct']):best=q,z
    return best
def diagnostics(a,parts):
    rows=[];policies=[];front=[];silver=[];bycohort=[];ranking=[];calbest=None
    # Each view scored on five disjoint historical calibration folds.
    for view in VIEWS:
        c=pd.concat([x[view+'_CAL'] for x in parts],ignore_index=True);u=pd.concat([x[view+'_AUDIT'] for x in parts],ignore_index=True)
        need(c.truth.is_unique and u.truth.is_unique and not set(c.truth)&set(u.truth),'pooled group overlap')
        for phase,tt in [('CAL_POOLED',c),('AUDIT_V4N',u)]:
            for z,t2 in [('ALL',tt)]+list(tt.groupby('scenario')):
                kn=t2.known.to_numpy(bool);good=t2.correct.to_numpy(bool);el=t2.eligible.to_numpy(bool)
                ranking.append(dict(view=view,phase=phase,scenario=z,groups=len(t2),known=int(kn.sum()),known_with_candidate=int((kn&t2.score.notna().to_numpy()).sum()),
                    correct_top=int((kn&good).sum()),correct_top_eligible=int((kn&good&el).sum()),unknown_with_candidate=int((~kn&t2.score.notna().to_numpy()).sum()),unknown_eligible=int((~kn&el).sum())))
        b.save_tsv(a.output/'ranking.tsv',ranking)
        for gate in GATES:
            gold,fr,nscan,pooled_only=best_policy(c,gate)
            policies.append(dict(view=view,gate=gate,scans=nscan,selected=bool(gold),policy=json.dumps(gold,sort_keys=True),pooled_only_policy=json.dumps(pooled_only,sort_keys=True)))
            if gold and (calbest is None or gold['cal_correct']>calbest[2]['cal_correct']):calbest=(view,gate,gold)
            for phase,tt in [('CAL_POOLED',c),('AUDIT_V4N',u)]:
                for z,t2 in [('ALL',tt)]+list(tt.groupby('scenario')):
                    ac=accept(t2,gold)
                    rows.append(dict(view=view,gate=gate,phase=phase,scenario=z,selected=bool(gold),**details(t2,ac)))
                    if phase=='AUDIT_V4N' and gold and z=='ALL':
                        # Per-fold outcomes are diagnostic; pooling must not hide unstable folds.
                        for k,sub in t2.groupby('fold'):
                            rows.append(dict(view=view,gate=gate,phase=phase,scenario='FOLD_'+str(k),selected=True,**details(sub,accept(sub,gold))))
                        for pc,gp in t2.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                            if len(gp)>=100:bycohort.append(dict(view=view,gate=gate,pcdt=pc,**details(gp,accept(gp,gold))))
                for target,p in fr.items():
                    front.append(dict(view=view,gate=gate,phase=phase,target_precision=target,policy=json.dumps(p,sort_keys=True),**details(tt,accept(tt,p))))
            for target in (.98,.99):
                ext=nested_silver(c,gold,target)
                if ext is None:continue
                pol,_=ext
                for phase,tt in [('CAL_POOLED',c),('AUDIT_V4N',u)]:
                    extra=accept(tt,pol)&~accept(tt,gold)
                    silver.append(dict(view=view,gate=gate,phase=phase,target_precision=target,gold_correct=int((accept(tt,gold)&tt.correct.to_numpy()).sum()),policy=json.dumps(pol,sort_keys=True),**details(tt,extra)))
            b.save_tsv(a.output/'metricas.tsv',rows);b.save_tsv(a.output/'politicas.tsv',policies);b.save_tsv(a.output/'fronteira.tsv',front)
            b.save_tsv(a.output/'prata_incremental.tsv',silver);b.save_tsv(a.output/'pcdt.tsv',bycohort)
            log('POOLED',view,gate,'gold_cal',gold['cal_correct'] if gold else 0)
    if not silver:(a.output/'prata_incremental.tsv').write_text('status\nNO_NESTED_SILVER\n')
    if not bycohort:(a.output/'pcdt.tsv').write_text('status\nNO_GOLD_POLICY\n')
    if not front:(a.output/'fronteira.tsv').write_text('status\nNO_FRONTIER\n')
    return calbest
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--output',type=Path)
    ap.add_argument('--memory',default='22GB');ap.add_argument('--sql-threads',type=int,default=1);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--negatives',type=int,default=16);ap.add_argument('--budget-min',type=int,default=420);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);o.f.verify();need(sha(o.__file__)==O_PIN and sha(n.__file__)==o.N_PIN,'parent code')
    if a.self_test:
        t=pd.DataFrame(dict(known=[True]*500+[False]*500,correct=[True]*500+[False]*500,unknown_reason=['KNOWN']*500+['NATURAL']*500,eligible=True,margin=.4,votes=5,r_cep_overlap_n=1,same_reg=1,same_med=1,same_cnes=1,pool=1,bg=0,gate_PAIR=[.999]*500+[.1]*500,fold=np.arange(1000)%5))
        p,fr,_,_=best_policy(t,'PAIR');need(p is not None and details(t,accept(t,p))['correct']==500,'pooled synthetic gate')
        t.loc[500,'gate_PAIR']=.999;z=details(t,accept(t,p));need(z['wrong_unknown']==1 and not z['pass_gate'],'unknown rejection test')
        log('SELFTEST_OK V4P: pooled threshold and unknown population guard');return
    need(a.output and 8<=a.negatives<=64 and 1<=a.ml_threads<=10 and a.sql_threads==1 and 10<=a.budget_min<=720,'args')
    a.root=Path('/dados/abertos/suslabx/state/identity');a.v4o=a.root/'pid_v4o_20261224';a.v4n=a.root/'pid_v4n_20261224'
    need(all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in (a.v4o,a.v4n)),'new output')
    a.start=time.monotonic();a.output.mkdir(parents=True,exist_ok=True,mode=0o700);a.p=a.output/'private';a.p.mkdir(exist_ok=True,mode=0o700)
    def report(status,**kw):e.atomic(a.output/'status.json',dict(status=status,elapsed_minutes=round((time.monotonic()-a.start)/60,2),production_assignments=0,test_consumed=False,independent_test_required=True,**kw))
    with contextlib.ExitStack() as stack:
        for path in (a.v4n,a.v4o,a.output):
            fd=stack.enter_context((path/'.lock').open('a' if path==a.output else 'rb'));fcntl.flock(fd,(fcntl.LOCK_EX if path==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        st=e.loadj(a.v4o/'status.json');mf=e.loadj(a.v4o/'manifest.json')
        need(st['status']=='V4O_COMPLETE' and not st['test_consumed'] and st['production_assignments']==0 and mf['code']==O_PIN and mf['parent']==sha(a.v4n/'manifest.json'),'V4O provenance')
        bs=blocks(a);sources=[b.stat(x) for _,_,p,t,f,v,_ in bs for x in (p,t,f,v)]
        fp=dict(code=sha(__file__),parent=sha(a.v4o/'manifest.json'),parent_status=sha(a.v4o/'status.json'),sources=sources,
            negatives=a.negatives,memory=a.memory,threads=a.ml_threads)
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==json.loads(json.dumps(fp)),'manifest changed')
        else:e.atomic(p,fp)
        a.msha=sha(p);report('V4P_LOAD')
        data,rich=load(a,bs);p,t=data['HIST'];q,u=data['AUDIT'];need(len(t)==st['train_groups'] and len(u)==st['audit_groups'],'cached group counts')
        b.save_tsv(a.output/'atributos.tsv',[dict(feature=x,compact=x in o.BASE_FEATS,pcdt=x in PROXY) for x in list(dict.fromkeys(o.BASE_FEATS+rich+list(PROXY)))])
        parts=[]
        for k in range(5):
            cache=a.p/f'fold_{k}.joblib';old=g.cached(a,cache)
            if old is None:
                if time.monotonic()-a.start>=a.budget_min*60:report('V4P_BUDGET_STOP',completed_folds=len(parts));return
                log('FOLD_START',k);old=fold(a,p,t,q,u,rich,k);g.save(a,cache,old)
            parts.append(old);report('V4P_RUNNING',completed_folds=len(parts),planned_folds=5);log('FOLD_DONE',k)
        del data,p,t,q,u;gc.collect()
        report('V4P_CALIBRATING',completed_folds=5,planned_folds=5)
        winner=diagnostics(a,parts);b.verify(sources)
        report('V4P_COMPLETE',completed_folds=5,planned_folds=5,selected_cal=None if winner is None else dict(view=winner[0],gate=winner[1],policy=winner[2]),
            warning='Historical OOF calibration and V4N DEV audit only; no independent homologation. Gold and nested silver diagnostic, never assignments. Prior projection conditional on rate transport.')
if __name__=='__main__':main()
