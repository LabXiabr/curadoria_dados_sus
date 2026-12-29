#!/usr/bin/env python3
"""V4E: selective linkage under low reference prevalence.
Private research, no PID publication. Reuse V4D development blocks only.
Separate rank FIT, grouped rejection GATE, CAL, frozen fresh TEST.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,fcntl,json,hashlib,math,sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import duckdb,numpy as np,pandas as pd,joblib
from sklearn.ensemble import HistGradientBoostingClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v4d_suite as d
b=d.b;v=d.v3m.v2
D_SHA='1ec1080db828baf94b30891d15d5c550fd4f53ab40b48100fcd0697f15907215'
SCOPES={'RECENT':(0,6,('GATE',),('CAL',)),
        'GAP':(7,18,('GATE_GAP',),('CAL_GAP',)),
        'LONG':(19,36,('GATE_LONG','GATE_XLONG'),('CAL_LONG','CAL_XLONG'))}
RANKS=('HGB_COMPACT','HGB_RICH','HGB_GAP','CONSENSUS')
MODELS=('BIN_1','BIN_8','BIN_24','THREE_8','OPEN_8','TREES_8')
PRIORS=(.05,.10,.20)
RULES=('ALL','DUAL','CEP_BIRTH','CLINICAL','UNIQUE','STRONG','POOL8')
SCORES=(.6,.8,.95,.99)
MARGINS=(.02,.10,.30,.55)
GATES=(.5,.7,.85,.95,.97,.98,.99,.995,.997,.999,.9995,.9999)
need=d.need;sha=d.sha;st=d.st;log=d.log
def dump(path,obj):
    tmp=path.with_suffix('.tmp');joblib.dump(obj,tmp,compress=3);os.replace(tmp,path)
def loadj(path):return b.read(path)
def atomic(path,obj):b.atomic(path,obj)
def verify_modules():
    need(sha(d.__file__)==D_SHA,'V4D pin mismatch')
    for m,k in [(b,'b'),(d.c4,'c'),(d.v3m,'v3'),(v,'v2')]:
        need(sha(m.__file__)==d.PIN[k],'module pin mismatch '+k)

def make_hgb(leaf=31,it=200):
    return HistGradientBoostingClassifier(max_iter=it,learning_rate=.055,max_leaf_nodes=leaf,
          min_samples_leaf=50,l2_regularization=5.,early_stopping=False,random_state=36225)
def train_gate(a,t,meta,kind):
    t=t[t.best_ref.notna()]
    X=t[meta].to_numpy(np.float32);known=t.known.to_numpy(bool)
    y=t.top_correct.to_numpy(np.int8);w=np.where(known,1.,float(kind.split('_')[-1]))
    need(y.sum()>=100 and (y==0).sum()>=100,'GATE insufficient classes')
    with threadpool_limits(limits=a.ml_threads):
        if kind.startswith('BIN'):
            return (make_hgb().fit(X,y,sample_weight=w),)
        if kind.startswith('THREE'):
            yy=np.where(y==1,2,np.where(known,1,0))
            need(len(set(yy))==3,'GATE missing class')
            return (make_hgb(31,240).fit(X,yy,sample_weight=w),)
        if kind.startswith('OPEN'):
            need(known.sum()>=100 and (~known).sum()>=100 and (y[known]==0).sum()>=50,'GATE open classes')
            return (make_hgb(31,230).fit(X,known.astype(int),sample_weight=w),
                    make_hgb(15,200).fit(X[known],y[known]))
        if kind.startswith('TREES'):
            return (ExtraTreesClassifier(n_estimators=160,max_depth=24,min_samples_leaf=4,max_features=.75,
                n_jobs=a.ml_threads,random_state=36225).fit(np.nan_to_num(X,nan=-1.),y,sample_weight=w),)
        raise ValueError(kind)
def proba(a,t,meta,kind,m):
    code='HGB_3CLASS' if kind.startswith('THREE') else 'HGB_OPEN' if kind.startswith('OPEN') else 'EXTRATREES' if kind.startswith('TREES') else 'HGB_BINARY'
    return d.probability(a,t,meta,code,m)
def cv(a,g,meta,kind):
    out=np.full(len(g),np.nan);fold=np.full(len(g),-1)
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(g,groups=g.truth)):
        need(set(g.truth.iloc[tr]).isdisjoint(g.truth.iloc[va]),'fold overlap')
        m=train_gate(a,g.iloc[tr],meta,kind)
        out[va]=proba(a,g.iloc[va],meta,kind,m);fold[va]=i
    need((fold>=0).all() and np.isfinite(out[g.best_ref.notna()]).all(),'incomplete OOF')
    return g.assign(rejector_score=out,fold=fold),train_gate(a,g,meta,kind)
def consensus(frames,metas):
    # Rich rank provides candidate; agreement is purely on its candidate, not
    # on ground truth. All ranks independently fitted on FIT only.
    t=frames['HGB_RICH'].copy();idx=t.set_index('eid')
    votes=np.where(idx.best_ref.notna(),1,0)
    minscore=idx.score.fillna(0).to_numpy().copy();minmargin=idx.margin.fillna(0).to_numpy().copy()
    other=np.zeros(len(idx));meta=list(metas['HGB_RICH'])
    for k in ('HGB_COMPACT','HGB_GAP'):
        x=frames[k].set_index('eid').reindex(idx.index)
        need(len(x)==len(idx) and x.truth.eq(idx.truth).all(),'rank target mismatch')
        agree=idx.best_ref.notna()&idx.best_ref.eq(x.best_ref).fillna(False)
        votes+=agree.to_numpy(int)
        minscore=np.minimum(minscore,np.where(agree,x.score.fillna(0),minscore))
        minmargin=np.minimum(minmargin,np.where(agree,x.margin.fillna(0),minmargin))
        other=np.maximum(other,np.where(agree,0,x.score.fillna(0)))
        idx['vote_'+k]=agree.to_numpy(int);meta.append('vote_'+k)
    idx['rank_agree']=votes;idx['agree_min_score']=minscore;idx['agree_min_margin']=minmargin;idx['disagree_max_score']=other
    meta+=['rank_agree','agree_min_score','agree_min_margin','disagree_max_score']
    return idx.reset_index(),meta

class Eval:
    """Observed grouped precision + prior-standardized one-episode-per-group PPV.
    Projection assumes conditional rates transport; not a confidence guarantee.
    """
    def __init__(self,t):
        self.t=t;self.raw=d.Metrics(t)
        # deterministic, label-independent choice of representative episode
        ii=t.assign(_idx=np.arange(len(t))).sort_values(['eid','_idx']).drop_duplicates('truth')._idx.to_numpy()
        self.ii=ii;self.kn=t.known.to_numpy(bool)[ii];self.good=t.top_correct.to_numpy(bool)[ii]
        self.nk=int(self.kn.sum());self.nu=len(ii)-self.nk
        self.reasons={}
        if 'unknown_reason' in t:
            why=t.unknown_reason.astype(str).to_numpy()[ii]
            for name in ('NATURAL','MASKED'):
                x=(~self.kn)&(why==name);self.reasons[name]=(x,int(x.sum()))
    def project(self,m,detail=False):
        z=np.asarray(m,dtype=bool)[self.ii]
        ck=int((z&self.kn&self.good).sum());wk=int((z&self.kn&~self.good).sum());wu=int((z&~self.kn).sum())
        r=ck/max(self.nk,1);f=wk/max(self.nk,1);q=wu/max(self.nu,1)
        reason_rates={}
        for name,(ix,nn) in self.reasons.items():
            xx=int((z&ix).sum());rate=xx/max(nn,1)
            reason_rates[name]={'groups':nn,'accepted':xx,'rate':rate,**({'ci95_upper':b.wilson(xx,nn)[1]} if detail else {})}
            # Guard against a favorable mix of masked and genuinely absent
            # references. Too-small strata are reported but not used to
            # estimate a worst-case conditional rate.
            if nn>=400:q=max(q,rate)
        def pp(p,rr,ff,qq):
            den=p*(rr+ff)+(1-p)*qq
            return p*rr/den if den>0 else 0.
        vals=[pp(p,r,f,q) for p in PRIORS]
        ok=bool(self.nk>=400 and self.nu>=400 and all(x>=.99 for x in vals))
        if not detail:return ok,vals[0]
        rl=b.wilson(ck,self.nk)[0];fu=b.wilson(wk,self.nk)[1];qu=b.wilson(wu,self.nu)[1]
        for x in reason_rates.values():
            if x['groups']>=400:qu=max(qu,x['ci95_upper'])
        return {'known_groups':self.nk,'unknown_groups':self.nu,'known_correct':ck,'known_wrong':wk,
          'unknown_wrong':wu,'recall_known':r,'wrong_known_rate':f,'false_unknown_rate':wu/max(self.nu,1),
          'worst_unknown_rate':q,'unknown_by_reason':reason_rates,
          'ppv':{str(p):x for p,x in zip(PRIORS,vals)},
          'ppv_bound_diagnostic':{str(p):pp(p,rl,fu,qu) for p in PRIORS},'prior_ok':ok}
    def metrics(self,m):
        r=self.raw(m);s=self.project(m,True)
        return {**r,'shift':s,'pass':bool(r['gate_dev'] and s['prior_ok'])}

def rule_mask(t,scope,rule,rank):
    lo,hi,_,_=SCOPES[scope]
    m=(t.best_ref.notna()&(t.ncand<=64)&(t.cep_n<=64)&(t.union_n<=64)&(t.top_sex_match==1)&
       t.top_gap_months.between(lo,hi)&(t.margin>1.e-9))
    if rank=='CONSENSUS':m &= t.rank_agree.ge(2)
    if rule=='DUAL':m &= t.dual_top.eq(1)
    elif rule=='CEP_BIRTH':m &= t.cep_birth_top.eq(1)
    elif rule=='CLINICAL':m &= t.clinical_top.eq(1)&t.comp_clinical.le(1)
    elif rule=='UNIQUE':m &= t.cep_birth_top.eq(1)&t.comp_precise.eq(1)&t.comp_clinical.le(1)
    elif rule=='STRONG':m &= (t.clinical_top.eq(1)&t.comp_precise.eq(1)&t.comp_clinical.eq(1)&
                                  t.top_last_regimens_j.ge(.5)&t.top_last_dose_patterns_j.ge(.5))
    elif rule=='POOL8':m &= t.union_n.le(8)&t.cep_birth_top.eq(1)
    elif rule=='VOTE3':m &= t.rank_agree.eq(3)
    elif rule!='ALL':raise ValueError(rule)
    return m.to_numpy(bool)
def apply(t,p):
    return rule_mask(t,p['scope'],p['rule'],p['rank'])&(t.score.to_numpy()>=p['pair_min'])&(
      t.margin.to_numpy()>=p['margin_min'])&(t.rejector_score.to_numpy()>=p['gate_min'])
def qmetric(ms):
    return min(min((m['precision'] or 0)/.99,m['group_ci95_lower']/.99,.01/max(m['unknown_ci95_upper'],1.e-12),
      m['accepted_groups']/400,m['unknown_groups']/400,m['shift']['ppv']['0.05']/.99) for m in ms.values())
def evaluate(ts,p):
    return {z:Eval(t).metrics(apply(t,p)) for z,t in ts.items()}
def pick_oof(g,scope,rank,kind,u):
    _,_,zs,_=SCOPES[scope];ts={z:g[g.scenario==z].copy() for z in zs}
    eng={z:Eval(t) for z,t in ts.items()}
    arr={z:(t.score.to_numpy(),t.margin.to_numpy(),t.rejector_score.to_numpy()) for z,t in ts.items()}
    rules=RULES+('VOTE3',) if rank=='CONSENSUS' else RULES
    total=passed=0;best=[];rule_best={}
    for rule in rules:
        base={z:rule_mask(ts[z],scope,rule,rank) for z in zs}
        for s in SCORES:
          for margin in MARGINS:
            for gate in GATES:
                total+=1
                p={'uf':u,'scope':scope,'rank':rank,'gate':kind,'rule':rule,
                   'pair_min':s,'margin_min':margin,'gate_min':gate}
                masks={z:base[z]&(arr[z][0]>=s)&(arr[z][1]>=margin)&(arr[z][2]>=gate) for z in zs}
                # Compute projected screen first; keep a near-miss even if no rule passes.
                proj=[eng[z].project(masks[z]) for z in zs]
                if not all(x[0] for x in proj) and rule in rule_best and rule_best[rule][0][0]:
                    continue
                ms={z:eng[z].metrics(masks[z]) for z in zs};ok=all(x['pass'] for x in ms.values())
                nc=sum(x['correct'] for x in ms.values());qm=qmetric(ms)
                key=(ok,nc if ok else qm,qm,nc)
                if ok:passed+=1
                entry=(key,p,ms)
                if rule not in rule_best or key>rule_best[rule][0]:rule_best[rule]=entry
                if len(best)<4 or key>best[-1][0]:
                    best.append(entry);best=sorted(best,key=lambda x:x[0],reverse=True)[:4]
    out=[];seen=set()
    for x in best+list(rule_best.values()):
        key=json.dumps(x[1],sort_keys=True)
        if key not in seen:out.append(x);seen.add(key)
    return out,{'uf':u,'scope':scope,'rank':rank,'gate':kind,'grid':total,'oof_pass':passed}

def score_cache(a,u,blocks):
    base=a.output/'private_dev'/u;base.mkdir(parents=True,exist_ok=True,mode=0o700)
    paths=[st(Path(x[i])) for x in d.enc_blocks(blocks).values() for i in (0,1,3)]
    frame={};meta={};saved={}
    db=b.connect(a,base/'spill')
    try:
        d.assert_roles(db,blocks,a.v3/'private'/'reserve'/'heldout.parquet')
        for rank in d.RANKS:
            dr=base/rank;dr.mkdir(exist_ok=True,mode=0o700)
            fp={'manifest':a.msha,'rank':rank,'source':paths};name=dr/'cache.joblib'
            if d.artifact(dr,[name.name],fp):
                obj=joblib.load(name);log('REUSE SCORE',u,rank)
            else:
                log('RANK FIT',u,rank)
                model,cols=d.fit_rank(a,db,blocks,rank);frames={};m=None
                for z in d.GATE+d.CAL:
                    t,mm,_=d.score(a,db,blocks[z],model,cols,rank)
                    need(m is None or m==mm,'rank meta mismatch');m=mm
                    frames[z]=t.assign(scenario=z)
                    log('SCORE',u,rank,z,len(t))
                obj={'rank':model,'features':cols,'meta':m,'frames':frames}
                dump(name,obj);b.verify(paths);d.finish(dr,[name.name],fp)
            frame[rank]=obj['frames'];meta[rank]=obj['meta'];saved[rank]={'path':str(name),'sha256':sha(name)}
            del obj
        frame['CONSENSUS']={}
        for z in d.GATE+d.CAL:
            t,m=consensus({r:frame[r][z] for r in d.RANKS},meta)
            frame['CONSENSUS'][z]=t;meta['CONSENSUS']=m
        return frame,meta,saved
    finally:db.close()

def train_u(a,u,blocks):
    frames,metas,saved=score_cache(a,u,blocks)
    records=[];grids=[];winners={};fold_rows=[];all_best={}
    for scope,(_,_,gzs,czs) in SCOPES.items():
      for rank in RANKS:
        meta=metas[rank];g=pd.concat([frames[rank][z] for z in gzs],ignore_index=True)
        for kind in MODELS:
            dr=a.output/'private_dev'/u/f'{scope}_{rank}_{kind}';dr.mkdir(exist_ok=True,mode=0o700)
            result=dr/'result.json';modelpath=dr/'gate.joblib'
            if result.exists():
                obj=loadj(result);need(obj['manifest']==a.msha,'experiment checkpoint mismatch')
                if obj['winner']:need(sha(modelpath)==obj['model_sha256'],'checkpoint model damaged')
                log('REUSE EXP',u,scope,rank,kind)
            else:
                log('EXPERIMENT',u,scope,rank,kind)
                oof,m=cv(a,g,meta,kind)
                picked,grid=pick_oof(oof,scope,rank,kind,u)
                cal={z:frames[rank][z].assign(rejector_score=proba(a,frames[rank][z],meta,kind,m)) for z in czs}
                rows=[];win=None;close=None;frows=[]
                for key,p,om in picked:
                    cm=evaluate(cal,p);ok=bool(key[0] and all(x['pass'] for x in cm.values()))
                    row={'policy':p,'oof':om,'cal':cm,'pass':ok}
                    rows.append(row)
                    cq=min(qmetric(om),qmetric(cm));nc=sum(x['correct'] for x in cm.values())
                    if close is None or (cq,nc)>(close[0],close[1]):close=(cq,nc,row)
                    if ok and (win is None or nc>win[0]):win=(nc,row)
                if win:
                    dump(modelpath,{'gate':m,'meta':meta,'policy':win[1]['policy']})
                    for z in gzs:
                        for fi in range(5):
                            tt=oof[(oof.scenario==z)&(oof.fold==fi)]
                            mm=Eval(tt).metrics(apply(tt,win[1]['policy']))
                            frows.append({'uf':u,'scope':scope,'rank':rank,'gate':kind,'scenario':z,'fold':fi,
                               **{k:x for k,x in mm.items() if k!='shift'},'ppv05':mm['shift']['ppv']['0.05']})
                    log('DEV PASS',u,scope,rank,kind,win[0])
                obj={'manifest':a.msha,'grid':grid,'rows':rows,'winner':win[1] if win else None,
                    'winner_n':win[0] if win else 0,'model_sha256':sha(modelpath) if win else None,
                    'closest':close[2],'closest_q':close[0],'folds':frows}
                atomic(result,obj)
            grids.append(obj['grid'])
            for row in obj['rows']:
                records.append({**row['policy'],'pass':row['pass'],
                    'oof_json':json.dumps(row['oof'],sort_keys=True),'cal_json':json.dumps(row['cal'],sort_keys=True)})
            if scope not in all_best or obj['closest_q']>all_best[scope][0]:
                all_best[scope]=(obj['closest_q'],obj['closest'])
            if obj['winner'] and (scope not in winners or obj['winner_n']>winners[scope]['n']):
                winners[scope]={'n':obj['winner_n'],'result':obj['winner'],'model':str(modelpath),
                    'model_sha256':obj['model_sha256'],'folds':obj['folds']}
            del obj
            # Aggregate-only progress, private models have separate checkpoints.
            b.save_tsv(a.output/f'{u}_experimentos.tsv',records);b.save_tsv(a.output/f'{u}_grade.tsv',grids)
        del g
    for x in winners.values():fold_rows+=x['folds']
    if fold_rows:b.save_tsv(a.output/f'{u}_folds.tsv',fold_rows)
    return {'uf':u,'rank_cache':saved,'winners':winners,'closest':{z:x[1] for z,x in all_best.items()}}

# A previously unused historical target semester, built only if DEV passes.
HIST='T_202207_202212'
def build_history(a):
    base=a.output/'private_test'/'history';base.mkdir(parents=True,exist_ok=True,mode=0o700)
    files={};checks={}
    for u in b.UFS:
        months=[a.v2/'private'/f'mes_{u}_{m}'/'mensal.parquet' for m in b.months(HIST)]
        src=[b.checked(a.v2,x) for x in months];files[u]=[]
        for j in range(v.EP_SHARDS):
            out=base/f'ep_{u}_{j:02d}';out.mkdir(exist_ok=True,mode=0o700)
            first=a.v2/'private'/f'timeline_{u}_{j:02d}'/'first.parquet'
            fp={'manifest':a.msha,'sources':src+[b.checked(a.v2,first)],'shard':j,'uf':u}
            f=out/'episodios.parquet'
            if not d.artifact(out,[f.name],fp):
                c=b.connect(a,out/'spill')
                try:v.episodes(c,out,u,months,j,first,v.mi(202207))
                finally:c.close()
                b.verify(fp['sources']);d.finish(out,[f.name],fp)
            files[u].append(f);checks[str(f)]=st(f)
    aud=[];allf=[f for u in b.UFS for f in files[u]]
    for j in range(v.AUDIT_SHARDS):
        out=base/f'audit_{j:02d}';out.mkdir(exist_ok=True,mode=0o700)
        fp={'manifest':a.msha,'sources':[st(f) for f in allf],'shard':j};f=out/'auditoria.parquet'
        if not d.artifact(out,[f.name],fp):
            c=b.connect(a,out/'spill')
            try:v.audit(c,out,allf,j)
            finally:c.close()
            b.verify(fp['sources']);d.finish(out,[f.name],fp)
        aud.append(f);checks[str(f)]=st(f)
    return files,aud,checks
def test_protocol(plans,u):
    # Fixed before scores. LATE is mandatory for contemporary transport;
    # SP bridge was never opened in V4D. HIST is supporting, not a substitute.
    late=dict(plans['LATE_'+u]);late['split']='TEST'
    bridge=dict(plans['TEST_'+u]);bridge['split']='TEST'
    hist=dict(uf=u,split='TEST',sample='V4E_HIST',target=HIST,anchor='A_201907_202206',cut=202206)
    primary={'LATE':late}
    if u=='SP':primary['BRIDGE']=bridge
    primary['HIST']=hist
    out={}
    for name,p in primary.items():
        if name=='HIST':cuts={'GAP':('A_201901_202112',202112),'LONG':('A_201801_202012',202012)}
        elif name=='BRIDGE':cuts={'GAP':(plans['TEST_GAP_'+u]['anchor'],plans['TEST_GAP_'+u]['cut']),
                                  'LONG':('A_202007_202306',202306)}
        else:
            cuts={'GAP':(bridge['anchor'],bridge['cut']),
                  'LONG':(plans['TEST_GAP_'+u]['anchor'],plans['TEST_GAP_'+u]['cut'])}
        out[name]={'RECENT':p,**{z:dict(p,anchor=an,cut=cut) for z,(an,cut) in cuts.items()}}
    return out

def exposed_sources(a,freeze):
    src=[]
    for f in ('seen.parquet','heldout.parquet'):
        p=a.v3/'private'/'reserve'/f;b.checked(a.v3,p);src.append(p)
    for u in b.UFS:
        for z in ('FIT_A','FIT_B','FIT_C','GATE','CAL'):
            p=a.v3/'private'/f'sample_{z}_{u}'/'targets.parquet';b.checked(a.v3,p);src.append(p)
        for z in d.v3m.DEVELOP:
            p=a.v3/'private'/f'pairs_{z}_{u}'/'pairs.parquet';b.checked(a.v3,p);src.append(p)
    for run in (a.v4b,a.v4c):src+=sorted(run.glob('*/features.parquet'))
    for us in freeze['blocks'].values():src += [Path(x[0]) for x in us.values()]
    # Exclude every consumed V4D target, and its observed candidate references.
    old=a.v4d/'private_test'
    marker=old/'reserve.json'
    if marker.exists():
        j=loadj(marker);b.verify(j['samples']);src += [Path(x[0]) for x in j['samples']]
        src+=sorted(old.glob('*/v4/features.parquet'))
    need(any(str(p).endswith('GO_sample.parquet') for p in src),'missing consumed GO sample')
    return list(dict.fromkeys(src))
def reserve(a,frozen,plans,history):
    base=a.output/'private_test';fl=base/'reserve.json'
    src=exposed_sources(a,a.oldfreeze);stats=[st(p) for p in src]
    fp={'manifest':a.msha,'freeze':sha(a.output/'freeze.json'),'sources':stats,'test_groups':a.test_groups}
    if fl.exists():
        j=loadj(fl);need(j['fingerprint']==fp,'test reservation changed');b.verify(j['samples']);return j
    files,aud,checks=history;c=b.connect(a,base/'spill')
    try:
        c.execute('CREATE TEMP TABLE exposed AS SELECT DISTINCT ref FROM '+b.pq(src)+' WHERE ref IS NOT NULL')
        report=[];samples=[]
        for fu in frozen:
            if not fu['winners']:continue
            u=fu['uf'];proto=test_protocol(plans,u)
            for name,ps in proto.items():
                p=ps['RECENT'];tp=p['target']
                ep=files[u] if tp==HIST else b.episodes(a.v2,tp,u)
                au=aud if tp==HIST else b.audits(a.v2,tp)
                ss=[checks[str(f)] if str(f) in checks else b.checked(a.v2,f) for f in ep+au]
                fn=base/f'{u}_{name}_sample.parquet'
                c.execute(f"""CREATE OR REPLACE TEMP VIEW elig AS SELECT e.eid,e.ref
                    FROM {b.pq(ep)} e JOIN {b.pq(au)} g USING(ref)
                    WHERE g.ok AND NOT EXISTS(SELECT 1 FROM exposed x WHERE e.ref=x.ref)""")
                # Natural group distribution, one episode per token, no tuning
                # on scores/labels. Cohorts do not share target groups.
                c.execute(f"""CREATE OR REPLACE TEMP TABLE selected_ref AS
                    SELECT ref FROM elig GROUP BY ref ORDER BY hash('v4e_20261221:'||ref),ref LIMIT {int(a.test_groups)}""")
                b.copy(c,fn,"""SELECT e.eid,e.ref FROM elig e JOIN selected_ref USING(ref)
                    QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v4e_episode:'||eid),eid)=1""")
                n,ng=c.execute('SELECT count(*),count(DISTINCT ref) FROM '+b.pq([fn])).fetchone()
                need(n==ng,'nonunique TEST group')
                need(c.execute('SELECT count(*) FROM '+b.pq([fn])+' JOIN exposed USING(ref)').fetchone()[0]==0,'exposed TEST')
                c.execute('INSERT INTO exposed SELECT ref FROM '+b.pq([fn])).fetchall()
                b.verify(ss);samples.append(st(fn));report.append({'uf':u,'cohort':name,'groups':int(ng),'sample':str(fn),'target':tp})
                log('RESERVE',u,name,ng)
        b.verify(stats)
        obj={'fingerprint':fp,'report':report,'samples':samples};atomic(fl,obj);return obj
    finally:c.close()
def test_block(a,u,name,scope,plan,sample,n,history,side):
    files,aud,checks=history
    out=a.output/'private_test'/f'{u}_{name}_{scope}';out.mkdir(exist_ok=True,mode=0o700)
    vdir=out/'v3';held=a.v3/'private'/'reserve'/'heldout.parquet'
    def paths(a,p):
        return (b.episodes(a.v2,p['anchor'],u),files[u],b.audits(a.v2,p['anchor']),aud)
    orig=b.checked
    def checked(run,p):
        if str(p) in checks:
            need(st(p)==checks[str(p)],'history changed');return checks[str(p)]
        return orig(run,p)
    if plan['target']==HIST:
        with patch.object(d,'paths',side_effect=paths),patch.object(b,'checked',side_effect=checked):
            d.pair_v3(a,plan,sample,held,vdir,False)
            r=d.augment(a,plan,sample,held,vdir,side,out/'v4',n,False)
    else:
        d.pair_v3(a,plan,sample,held,vdir,False)
        r=d.augment(a,plan,sample,held,vdir,side,out/'v4',n,False)
    return (*r,vdir/'pairs.parquet')
def final_test(a,frozen,plans):
    if not any(x['winners'] for x in frozen):return {'status':'NO_DEV_POLICY','test_consumed':False,'results':[]}
    base=a.output/'private_test';base.mkdir(exist_ok=True,mode=0o700)
    history=build_history(a);r=reserve(a,frozen,plans,history)
    rows=[]
    for fu in frozen:
        if not fu['winners']:continue
        u=fu['uf'];pmap=test_protocol(plans,u);ranks={}
        for k,x in fu['rank_cache'].items():
            need(sha(x['path'])==x['sha256'],'frozen rank cache changed')
            obj=joblib.load(x['path']);ranks[k]=(obj['rank'],obj['features']);del obj
        for s,win in fu['winners'].items():
            need(sha(win['model'])==win['model_sha256'],'frozen gate changed')
            model=joblib.load(win['model']);p=model['policy']
            for entry in (x for x in r['report'] if x['uf']==u):
                name=entry['cohort'];n=entry['groups'];plan=pmap[name][s]
                row={'uf':u,'scope':s,'cohort':name,'target':entry['target'],'groups':n,
                    'production_authorized':False,'anchor':plan['anchor']}
                if n<800:
                    rows.append({**row,'status':'INSUFFICIENT_FRESH_GROUPS'});continue
                log('TEST',u,name,s,n)
                side=d.test_sidecars(a,u,[plan])
                block=test_block(a,u,name,s,plan,Path(entry['sample']),n,history,side)
                db=b.connect(a,base/'score_spill')
                try:
                    if p['rank']=='CONSENSUS':
                        fs={};ms={}
                        for k,(m,cols) in ranks.items():fs[k],ms[k],_=d.score(a,db,block,m,cols,k)
                        t,meta=consensus(fs,ms)
                    else:
                        m,cols=ranks[p['rank']];t,meta,_=d.score(a,db,block,m,cols,p['rank'])
                finally:db.close()
                need(meta==model['meta'],'TEST meta mismatch')
                t['rejector_score']=proba(a,t,meta,p['gate'],model['gate'])
                m=Eval(t).metrics(apply(t,p))
                rows.append({**row,'status':'PASS' if m['pass'] else 'FAIL','metrics':m})
                atomic(a.output/'test_progress.json',{'rows':rows})
    return {'status':'TEST_COMPLETE','test_consumed':any('metrics' in r for r in rows),'results':rows,
            'warning':'No substitute cohort can override failed or insufficient LATE. No automatic PID output.'}

def selftest():
    from types import SimpleNamespace
    rng=np.random.default_rng(71);n=2500;k=np.arange(n)<1400;good=k&(rng.random(n)>.1)
    t=pd.DataFrame(dict(eid=['e'+str(i) for i in range(n)],truth=['g'+str(i) for i in range(n)],
       best_ref=np.where(good,['g'+str(i) for i in range(n)],'wrong'),known=k,top_correct=good,
       score=np.where(good,.99,.1),margin=.5,ncand=1,cep_n=1,union_n=1,top_sex_match=1,top_gap_months=3,
       dual_top=1,cep_birth_top=1,clinical_top=1,comp_precise=1,comp_clinical=1,
       top_last_regimens_j=1.,top_last_dose_patterns_j=1.,unknown_reason=np.where(k,'KNOWN',np.where(np.arange(n)%2==0,'MASKED','NATURAL'))))
    a=SimpleNamespace(ml_threads=1)
    e=Eval(t);m=e.metrics(good)
    need(m['pass'] and m['shift']['ppv']['0.05']==1.,'perfect accepted synthetic')
    bad=good|(~k&(np.arange(n)%50==0));need(not e.project(bad)[0],'prior shift false positives')
    t2=pd.concat([t,t.assign(eid='x'+t.eid)],ignore_index=True)
    need(Eval(t2).nk==e.nk,'groups duplicated')
    cons,meta=consensus({r:t for r in d.RANKS},{r:['score','margin'] for r in d.RANKS})
    need(cons.rank_agree.eq(3).all(),'consensus')
    for kind in MODELS:
        oof,_=cv(a,t.assign(scenario='GATE'),['score','margin'],kind)
        need(oof.loc[good,'rejector_score'].mean()>oof.loc[~good,'rejector_score'].mean(),'gate synthetic '+kind)
    t['rejector_score']=1.;p=dict(scope='RECENT',rank='HGB_RICH',rule='STRONG',pair_min=.6,margin_min=.02,gate_min=.5)
    t.loc[0,'ncand']=65;t.loc[1,'top_gap_months']=13
    need(not apply(t,p)[:2].any(),'strict mask')
    # Exercise selection and CAL on the synthetic fixture with a reduced grid.
    t.loc[0,'ncand']=1;t.loc[1,'top_gap_months']=3
    t['rejector_score']=np.where(good,.999,.01);t['scenario']='GATE'
    with patch(__name__+'.SCORES',(.6,)),patch(__name__+'.MARGINS',(.02,)),patch(__name__+'.GATES',(.5,)):
        picked,grid=pick_oof(t,'RECENT','HGB_RICH','BIN_1','GO')
    need(grid['oof_pass']>0 and any(x[0][0] for x in picked),'grid synthetic')
    pp=next(x[1] for x in picked if x[0][0]);need(evaluate({'CAL':t},pp)['CAL']['pass'],'CAL synthetic')
    log('SELFTEST_OK: low-prevalence PPV, subgroup stress, group de-duplication, all gates, rank consensus, grid, refusal guards')

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',default='/dados/abertos/suslabx');ap.add_argument('--output',type=Path)
    ap.add_argument('--memory',default='24GB');ap.add_argument('--ml-threads',type=int,default=4)
    ap.add_argument('--test-groups',type=int,default=30000);ap.add_argument('--uf',nargs='+',choices=b.UFS,default=list(b.UFS))
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--dev-only',action='store_true')
    a=ap.parse_args();os.umask(0o077);verify_modules()
    if a.self_test:selftest();return
    need(a.output and 1<=a.ml_threads<=8 and 800<=a.test_groups<=40000,'invalid arguments')
    root=Path(a.lake_root)/'state'/'identity'
    a.v2=root/'med_traj_v2_go_sp_20261213';a.v3=root/'med_traj_v3_go_sp_20261215'
    a.v4b=root/'pid_v4b_dev_20261218';a.v4c=root/'pid_v4c_dev_20261220';a.v4d=root/'pid_v4d_20261220'
    need(all(a.output.resolve()!=p.resolve() for p in (a.v2,a.v3,a.v4b,a.v4c,a.v4d)),'new output required')
    status=loadj(a.v4d/'status.json');need(status['status']=='V4D_COMPLETE' and status['production_assignments']==0,'V4D incomplete')
    need(status['test']['test_consumed'] and any(x['uf']=='GO' and x['status']=='TEST_FAILED' for x in status['test']['results']),
         'unexpected V4D test state, stop rather than adapt')
    a.oldfreeze=loadj(a.v4d/'freeze.json')
    mf=loadj(a.v4d/'manifest.json')
    need(mf['code']==D_SHA and a.oldfreeze['manifest']==sha(a.v4d/'manifest.json'),'V4D provenance')
    b.verify(a.oldfreeze['block_stats'])
    for p in (a.v2,a.v3,a.v4b,a.v4c):need(mf['sources'][p.name]==sha(p/'manifest.json'),'upstream provenance')
    cfg=loadj(a.v3/'manifest.json')['config'];plans=cfg['plans']
    a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    a.root_native=loadj(a.v2/'manifest.json')['config']['root']
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    (a.output/'private_dev').mkdir(exist_ok=True,mode=0o700)
    with (a.v4d/'.lock').open('rb') as src,(a.output/'.lock').open('a') as lock:
        fcntl.flock(src,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        fp={'code':sha(__file__),'v4d_freeze':sha(a.v4d/'freeze.json'),'v4d_status':sha(a.v4d/'status.json'),
            'uf':a.uf,'test_groups':a.test_groups,'ml_threads':a.ml_threads,'priors':PRIORS,
            'duckdb':duckdb.__version__,'sklearn':__import__('sklearn').__version__,
            'numpy':np.__version__,'pandas':pd.__version__}
        # normalize tuples for resume JSON comparison
        fp=json.loads(json.dumps(fp));manifest=a.output/'manifest.json'
        if manifest.exists():need(loadj(manifest)==fp,'changed configuration')
        else:atomic(manifest,fp)
        a.msha=sha(manifest);ff=a.output/'freeze.json'
        if ff.exists():
            j=loadj(ff);need(j['manifest']==a.msha,'freeze changed');frozen=j['policies']
        else:
            frozen=[]
            for u in a.uf:
                f=a.output/f'{u}_done.json'
                if f.exists():
                    j=loadj(f);need(j['manifest']==a.msha,'UF checkpoint changed');obj=j['result']
                else:
                    blocks=d.dec_blocks(a.oldfreeze['blocks'][u]);obj=train_u(a,u,blocks)
                    atomic(f,{'manifest':a.msha,'result':obj})
                frozen.append(obj)
            atomic(ff,{'manifest':a.msha,'policies':frozen})
        tf=a.output/'test_result.json'
        if a.dev_only:test={'status':'DEV_ONLY','test_consumed':False,'results':[]}
        elif tf.exists():
            j=loadj(tf);need(j['freeze_sha']==sha(ff),'test freeze changed');test=j['test']
        else:
            test=final_test(a,frozen,plans);atomic(tf,{'freeze_sha':sha(ff),'test':test})
        public=[]
        for fu in frozen:
            public.append({'uf':fu['uf'],'winners':{z:x['result'] for z,x in fu['winners'].items()},'closest':fu['closest']})
        atomic(a.output/'status.json',{'status':'V4E_COMPLETE','production_assignments':0,'fixed_policy':public,'test':test,
            'warning':'PPV prior projection is point scenario analysis, not a CI or proof of transport. Observed TEST group Wilson gates remain mandatory. No automatic production updates.'})
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
