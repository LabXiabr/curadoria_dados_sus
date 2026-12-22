#!/usr/bin/env python3
"""V4G SP AM: expanded development, strict open-set gates, feature ablation.
One episode per group per scenario, disjoint FIT/GATE/CAL by patient hash.
Reserve a 10% patient hash bucket (also excluded as development candidates).
V4F TEST is consumed; V4G tests only strictly fresh reserved groups if sufficient. No PID assignments.
Private checkpoints, aggregate outputs only. Reuses V2 and V4E historical Parquets.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,fcntl,hashlib,json,gc
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace
import numpy as np,pandas as pd,duckdb,joblib
from sklearn.ensemble import ExtraTreesClassifier,RandomForestClassifier,HistGradientBoostingClassifier
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.decomposition import TruncatedSVD
from sklearn.inspection import permutation_importance
from sklearn.model_selection import GroupShuffleSplit
from threadpoolctl import threadpool_limits
import suslabx_pid_v4f_factorial as f
e=f.e;d=f.d;b=f.b;v=f.v
need=f.need;sha=f.sha;st=f.st;log=f.log
PIN='e5b10514952144d8e1c6e190b6330b9d6817f8acb6ff585ae9f88a489a783c4a'
ROLE={**{z:'FIT' for z in f.FIT},**{z:'GATE' for z in f.GATE},**{z:'CAL' for z in f.CAL}}
PART={'FIT':(0,40),'GATE':(40,65),'CAL':(65,90),'HOLD':(90,100)}
SCENARIOS=list(f.FIT)+list(f.GATE)+list(f.CAL)
def bucket(expr):return "hash('v4g_person_20261222:'||"+expr+")%100"
def connect(a,spill):
    c=orig_connect(a,spill);c.execute(f'SET threads={a.sql_threads}').fetchall();return c
orig_connect=b.connect
def cached(a,path):
    mark=path.with_suffix('.json')
    if not mark.exists():return None
    j=e.loadj(mark);need(j['manifest']==a.msha and j['sha256']==sha(path),'invalid cache '+str(path));return joblib.load(path)
def save(a,path,obj,**extra):
    e.dump(path,obj);e.atomic(path.with_suffix('.json'),{'manifest':a.msha,'sha256':sha(path),**extra})
def history(a):
    root=a.v4e/'private_test'/'history'
    es=[root/f'ep_SP_{j:02d}'/'episodios.parquet' for j in range(v.EP_SHARDS)]
    au=[root/f'audit_{j:02d}'/'auditoria.parquet' for j in range(v.AUDIT_SHARDS)]
    checks={}
    for p in es+au:
        j=e.loadj(p.parent/'done.json');need(st(p)[1:]==j['files'][p.name],'history invalid')
        b.verify(j['fingerprint']['sources']);checks[str(p)]=st(p)
    return es,au,checks
def setup(a):
    a.oldfreeze=e.loadj(a.v4d/'freeze.json');b.verify(a.oldfreeze['block_stats'])
    cfg=e.loadj(a.v3/'manifest.json')['config'];a.plans=cfg['plans']
    a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    plans={z:dict(d.custom_plan(a.plans,'SP',z)[0]) for z in f.FIT+('GATE','CAL')}
    proto=e.test_protocol(a.plans,'SP')
    for z in ('BRIDGE','HIST'):plans[z]=dict(proto[z]['RECENT'])
    for z in ('LATE_TRAIN','LATE_CAL'):plans[z]=dict(proto['LATE']['RECENT'])
    for z,p in plans.items():p['split']='FIT_A' if ROLE[z]=='FIT' else ROLE[z]
    return plans
def pathset(a,p,hist):
    if p['target']==e.HIST:return b.episodes(a.v2,p['anchor'],'SP'),hist[0],b.audits(a.v2,p['anchor']),hist[1]
    return d.paths(a,p)
def inventory(a,plans,hist):
    p=a.output/'private'/'inventory.json'
    if p.exists():
        j=e.loadj(p);need(j['manifest']==a.msha,'inventory manifest');b.verify(j['sources']);b.verify(j['artifacts']);return j
    sources=[];all_ep=[];sides={}
    for z,pl in plans.items():
        eps,tar,aa,ta=pathset(a,pl,hist);all_ep+=eps+tar
        sources += eps+tar+aa+ta;sides[z]=f.sidecars(a,pl);sources+=list(sides[z].values())
    all_ep=list(dict.fromkeys(all_ep));sources=list(dict.fromkeys(sources))
    src=[hist[2].get(str(q)) or (b.checked(a.v2,q) if q.is_relative_to(a.v2) else st(q)) for q in sources]
    db=connect(a,a.output/'spill');out=a.output/'private'
    try:
        held=out/'held.parquet'
        # Full reserved hash bucket, not just sampled targets: excluded as
        # training distractors. Prior exposed tokens cannot be future TEST.
        b.copy(db,held,f"SELECT DISTINCT ref FROM {b.pq(all_ep)} WHERE ref IS NOT NULL AND {bucket('ref')}>=90")
        exposure=e.exposed_sources(a,a.oldfreeze)
        j=e.loadj(a.v4e/'private_test'/'reserve.json');b.verify(j['samples']);exposure += [Path(x[0]) for x in j['samples']]
        exposure += sorted((a.v4e/'private_test').glob('*/v4/features.parquet'))
        j=e.loadj(a.v4f/'private_test'/'reserve.json');b.verify([j['sample']]);exposure += [Path(j['sample'][0])]
        exposure += sorted((a.v4f/'private_test').glob('*/v4/features.parquet'))
        exposure=list(dict.fromkeys(exposure));src += [st(q) for q in exposure]
        db.execute(f"CREATE TEMP TABLE exposed AS SELECT DISTINCT ref FROM {b.pq(exposure)} WHERE ref IS NOT NULL")
        late=plans['LATE_CAL'];_,tar,_,ta=pathset(a,late,hist);anc,_,aa,_=pathset(a,late,hist)
        # Preserve any truly fresh recent groups, irrespective of hash bucket.
        fresh=out/'fresh_late.parquet'
        b.copy(db,fresh,f"""SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(ta)} g USING(ref)
            WHERE g.ok AND NOT EXISTS(SELECT 1 FROM exposed x WHERE x.ref=t.ref)
            QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4g_fresh:'||t.eid),t.eid)=1""")
        nn=db.execute(f'SELECT count(*) FROM {b.pq([fresh])}').fetchone()[0]
        kn=db.execute(f"""SELECT count(DISTINCT s.ref) FROM {b.pq([fresh])} s
            JOIN {b.pq(anc)} x USING(ref) JOIN {b.pq(aa)} g USING(ref)
            WHERE g.ok AND hash('v3_open:'||s.ref)%5<>0""").fetchone()[0]
        held2=out/'hold_all.parquet';b.copy(db,held2,f'SELECT ref FROM {b.pq([held])} UNION SELECT ref FROM {b.pq([fresh])}')
        summary=[];arts=[held,held2,fresh];blocks={}
        for z,pl in plans.items():
            _,tar,_,ta=pathset(a,pl,hist);lo,hi=PART[ROLE[z]]
            cap=a.fit_groups if ROLE[z]=='FIT' else a.gate_groups if ROLE[z]=='GATE' else a.cal_groups
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS
                SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(ta)} g USING(ref)
                WHERE g.ok AND {bucket('t.ref')} BETWEEN {lo} AND {hi-1}
                AND NOT EXISTS(SELECT 1 FROM {b.pq([held2])} h WHERE h.ref=t.ref)
                QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4g_ep:'||t.eid),t.eid)=1""")
            avail=db.execute('SELECT count(*) FROM elig').fetchone()[0]
            db.execute(f"""CREATE OR REPLACE TEMP TABLE chosen AS
                SELECT eid,ref,row_number() OVER(ORDER BY hash('v4g_sample:{z}:'||ref),ref) rn
                FROM elig ORDER BY rn LIMIT {cap}""")
            n=min(avail,cap);need(n>=800,'insufficient groups '+z)
            paths=[]
            for i in range((n+a.chunk-1)//a.chunk):
                q=out/f'sample_{z}_{i:02d}.parquet'
                b.copy(db,q,f'SELECT eid,ref FROM chosen WHERE rn BETWEEN {i*a.chunk+1} AND {(i+1)*a.chunk}')
                paths.append(str(q));arts.append(q)
            blocks[z]=paths;summary.append(dict(scenario=z,role=ROLE[z],available=int(avail),selected=int(n),shards=len(paths)))
            log('SAMPLE',z,n,'/',avail,'shards',len(paths))
        b.verify(src);j={'manifest':a.msha,'sources':src,'artifacts':[st(x) for x in arts],
            'samples':blocks,'held':str(held2),'summary':summary,'fresh_late':{'groups':int(nn),'known_possible':int(kn),'unknown_possible':int(nn-kn)}}
        e.atomic(p,j);b.save_tsv(a.output/'amostragem.tsv',summary)
        log('FRESH_LATE_RESERVED',nn,kn,nn-kn);return j
    finally:db.close()
def pair_block(a,pl,s,held,v3,v4,side,cap,dev):
    # DuckDB memory bound is shared by its workers, so retry with one
    # SQL thread if the requested parallel setting exhausts memory.
    threads=a.sql_threads
    try:
        for attempt in range(2):
            try:
                d.pair_v3(a,pl,s,held,v3,dev)
                return (*d.augment(a,pl,s,held,v3,side,v4,cap,dev),v3/'pairs.parquet')
            except duckdb.OutOfMemoryException:
                if attempt or threads==1:raise
                log('OOM_RETRY_SQL_THREADS_1',v3);a.sql_threads=1;gc.collect()
    finally:a.sql_threads=threads
def build(a,plans,hist,inv):
    held=Path(inv['held']);blocks={}
    original_checked=b.checked;original_paths=d.paths
    def checked(run,p):
        if str(p) in hist[2]:
            need(st(p)==hist[2][str(p)],'history changed');return hist[2][str(p)]
        return original_checked(run,p)
    def paths(a,p):
        if p['target']==e.HIST:return pathset(a,p,hist)
        return original_paths(a,p)
    with patch.object(b,'checked',side_effect=checked),patch.object(d,'paths',side_effect=paths):
        for z in SCENARIOS:
            pl=plans[z];side=f.sidecars(a,pl);blocks[z]=[]
            for i,s in enumerate(inv['samples'][z]):
                name=f'{z}_{i:02d}';root=a.output/'private'/'pairs'/name
                s=Path(s);v3=root/'v3';v4=root/'v4'
                block=pair_block(a,pl,s,held,v3,v4,side,a.chunk,True)
                blocks[z].append((name,block));log('BLOCK_OK',name)
    return blocks
def fit_svd(a,blocks,plans):
    p=a.output/'private'/'svd.joblib';old=cached(a,p)
    if old is not None:return old
    db=connect(a,a.output/'spill');ds=[]
    try:
        for z in f.FIT:
            for _,block in blocks[z]:
                p0,t,_=d.load(db,block,True);q,r=f.docs(db,a,plans[z],p0,t)
                ds+=f.texts(q.sample(min(len(q),10000),random_state=36226))
                ds+=f.texts(r.sample(min(len(r),15000),random_state=36226))
                del p0,t,q,r
    finally:db.close()
    vec=TfidfVectorizer(tokenizer=str.split,token_pattern=None,lowercase=False,min_df=2,max_features=40000,dtype=np.float32,sublinear_tf=True)
    x=vec.fit_transform(ds);need(min(x.shape)>128,'insufficient SVD')
    with threadpool_limits(limits=a.ml_threads):svd=TruncatedSVD(n_components=128,n_iter=6,random_state=36226).fit(x)
    obj={'vec':vec,'svd':svd,'n':128};save(a,p,obj,documents=len(ds),vocabulary=x.shape[1],components=128)
    log('SVD FIT',len(ds),x.shape[1],128);return obj
def train_data(a,blocks,plans,svd):
    xs=[];ys=[];ws=[];gs=[];cols=None
    db=connect(a,a.output/'spill')
    try:
        for z in f.FIT:
            for name,block in blocks[z]:
                p,t,fs=f.load_block(a,db,name,block,plans[z],svd)
                need(cols is None or cols==fs,'feature order changed');cols=fs
                neg=p[p.y==0].copy();neg['_route']=neg[['base_rank','cep_rank']].min(axis=1)
                neg=neg.sort_values(['eid','_route','ref']).groupby('eid',sort=False).head(a.negatives)
                fit=pd.concat([p[p.y==1],neg],ignore_index=True)
                n=(1-fit.y).groupby(fit.eid).transform('sum').to_numpy()
                xs.append(f.asx(fit,cols+f.SV));ys.append(fit.y.to_numpy(np.int8))
                ws.append(np.where(fit.y==1,1.,3./np.maximum(n,1)).astype(np.float32))
                gs.append(fit.eid.map(t.set_index('eid').truth).to_numpy())
                log('TRAIN_ROWS',name,len(fit));del p,t,neg,fit;gc.collect()
    finally:db.close()
    X=np.concatenate(xs);Y=np.concatenate(ys);W=np.concatenate(ws);G=np.concatenate(gs);del xs,ys,ws,gs
    need(Y.sum()>=100 and (Y==0).sum()>=100 and pd.notna(G).all(),'invalid FIT')
    return X,Y,W,G,cols+f.SV
def mkmodel(a,k,rank):
    if k=='ET':return ExtraTreesClassifier(n_estimators=140,max_depth=20,min_samples_leaf=7 if rank else 6,max_features=.75,n_jobs=a.ml_threads,random_state=36226)
    if k=='RF':return RandomForestClassifier(n_estimators=140,max_depth=20,min_samples_leaf=7 if rank else 6,max_features=.65,n_jobs=a.ml_threads,random_state=36226)
    if k=='HGB':return HistGradientBoostingClassifier(max_iter=210,learning_rate=.06,max_leaf_nodes=31,min_samples_leaf=45,l2_regularization=4,early_stopping=False,random_state=36226)
    raise ValueError(k)
def features(a,X,Y,W,G,cols):
    p=a.output/'private'/'selection.joblib';old=cached(a,p)
    if old is not None:return old
    rng=np.random.default_rng(36226)
    tr,va=next(GroupShuffleSplit(n_splits=1,test_size=.25,random_state=36226).split(X,Y,G))
    tr=rng.choice(tr,min(len(tr),300000),replace=False);va=rng.choice(va,min(len(va),16000),replace=False)
    out={};rows=[]
    for rep in ('RAW','SVD'):
        ix=np.array([i for i,c in enumerate(cols) if rep=='SVD' or c not in f.SV])
        xx=X[tr][:,ix];vv=X[va][:,ix]
        m=ExtraTreesClassifier(n_estimators=75,max_depth=14,min_samples_leaf=10,max_features=.75,n_jobs=a.ml_threads,random_state=36227)
        with threadpool_limits(limits=a.ml_threads):
            m.fit(xx,Y[tr],sample_weight=W[tr])
            imp=permutation_importance(m,vv,Y[va],scoring='average_precision',n_repeats=2,random_state=36226,n_jobs=1).importances_mean
        with np.errstate(invalid='ignore',divide='ignore'):corr=np.abs(np.corrcoef(xx[:min(60000,len(xx))],rowvar=False))
        # Preserve higher permutation-importance member of near-duplicate
        # features. Fill by rank if a 64-column subset would be too small.
        order=np.argsort(-imp,kind='stable');keep=[];rest=[]
        for i in order:
            if any(corr[i,j]>=.98 for j in keep):rest.append(i)
            else:keep.append(i)
        ordered=keep+rest;out[rep]={'ALL':ix.tolist(),'32':ix[ordered[:32]].tolist(),'64':ix[ordered[:64]].tolist()}
        for r,i in enumerate(ordered):rows.append(dict(representation=rep,feature=cols[ix[i]],rank=r+1,permutation_ap=float(imp[i]),redundant=int(i in rest)))
        del xx,vv,m;gc.collect()
    save(a,p,out);b.save_tsv(a.output/'features.tsv',rows);return out
class Adapter:
    def __init__(self,models,ix):self.models=models;self.ix=ix
    def predict_proba(self,x):
        xx=np.nan_to_num(x[:,self.ix],nan=-1.,posinf=-1.,neginf=-1.)
        s=np.mean([m.predict_proba(xx)[:,1] for m in self.models],axis=0)
        return np.column_stack([1-s,s])
def rank_models(a,blocks,plans,svd):
    base=a.output/'private'
    configs=[(r,'ALL',k) for r in ('RAW','SVD') for k in ('RF','ET','HGB','ENS')]+[(r,s,'ET') for r in ('RAW','SVD') for s in ('32','64')]
    mark=base/'rank_index.json'
    if mark.exists():
        j=e.loadj(mark);need(j['manifest']==a.msha,'rank index');b.verify(j['files']);return configs,j['cols'],j['selection']
    X,Y,W,G,cols=train_data(a,blocks,plans,svd);sel=features(a,X,Y,W,G,cols);del G
    paths=[]
    for rep,subset,k in configs:
        if k=='ENS':continue
        p=base/f'rank_{rep}_{subset}_{k}.joblib';m=cached(a,p)
        if m is None:
            log('FIT_RANK',rep,subset,k,len(Y),len(sel[rep][subset]))
            m=mkmodel(a,k,True)
            with threadpool_limits(limits=a.ml_threads):m.fit(X[:,sel[rep][subset]],Y,sample_weight=W)
            save(a,p,m)
        paths.append(st(p));del m;gc.collect()
    del X,Y,W;gc.collect()
    e.atomic(mark,{'manifest':a.msha,'files':paths,'cols':cols,'selection':sel});return configs,cols,sel
def score_config(a,blocks,plans,svd,rep,subset,k,cols,sel):
    base=a.output/'private';stem=f'{rep}_{subset}_{k}';rawcols=[x for x in cols if rep=='SVD' or x not in f.SV]
    fullidx=[cols.index(x) for x in rawcols];ix=[fullidx.index(i) for i in sel[rep][subset]]
    kinds=('RF','ET','HGB') if k=='ENS' else (k,)
    models=[cached(a,base/f'rank_{rep}_{subset}_{kk}.joblib') for kk in kinds];need(all(m is not None for m in models),'rank absent')
    adapter=Adapter(models,ix);frames={};meta=None
    db=connect(a,a.output/'spill')
    try:
        for z in f.GATE+f.CAL:
            pp=base/f'score_{stem}_{z}.joblib';old=cached(a,pp)
            if old is None:
                rr=[];mm=None
                for name,block in blocks[z]:
                    p,t,fs=f.load_block(a,db,name,block,plans[z],svd)
                    r,m=f.score_frame(a,p,t,rawcols,adapter)
                    if k=='ENS':
                        # Consensus vote uses each model with same subset.
                        idx=r.set_index('eid');votes=np.zeros(len(idx),np.int8)
                        for model in models:
                            q,_=f.score_frame(a,p,t,rawcols,Adapter([model],ix));q=q.set_index('eid').reindex(idx.index)
                            votes+=(idx.best_ref.notna()&idx.best_ref.eq(q.best_ref).fillna(False)).to_numpy(np.int8)
                        idx['rank_agree']=votes;r=idx.reset_index();m=m+['rank_agree']
                    need(mm is None or mm==m,'score columns changed');mm=m
                    rr.append(r.assign(scenario=z));del p,t,r;gc.collect()
                old=(pd.concat(rr,ignore_index=True),mm);save(a,pp,old);del rr
            r,m=old;need(meta is None or meta==m,'meta mismatch');meta=m
            need(r.truth.is_unique,'scenario not one group per row');frames[z]=r
            log('SCORE',stem,z,len(r))
    finally:db.close()
    return frames,meta
def gatefit(a,t,meta,kind):
    # Prioritize truly absent references. Keep masked examples, but weight
    # NATURAL 24x and MASKED 12x versus known; all evaluations unweighted.
    t=t[t.best_ref.notna()];X=f.asx(t,meta);y=t.top_correct.to_numpy(np.int8);known=t.known.to_numpy(bool)
    w=np.where(known,1.,np.where(t.unknown_reason.eq('NATURAL'),24.,12.))
    need(y.sum()>=100 and (y==0).sum()>=100,'gate labels')
    with threadpool_limits(limits=a.ml_threads):
        if kind=='OPEN':return (mkmodel(a,'HGB',False).fit(X,known.astype(int),sample_weight=w),
                                mkmodel(a,'HGB',False).fit(X[known],y[known]))
        return (mkmodel(a,kind,False).fit(X,y,sample_weight=w),)
def run_dev(a,blocks,plans,svd):
    configs,cols,sel=rank_models(a,blocks,plans,svd);rows=[];grades=[];winner=None
    original=e.rule_mask
    e.rule_mask=lambda *args,**kw:original(*args,**kw).copy()
    f.gate_fit=gatefit
    for rep,subset,k in configs:
        name=f'{rep}_{subset}_{k}';done=a.output/'private'/f'dev_{name}.json'
        if done.exists():
            j=e.loadj(done);need(j['manifest']==a.msha,'dev manifest')
        else:
            frames,meta=score_config(a,blocks,plans,svd,rep,subset,k,cols,sel)
            g=pd.concat([frames[z] for z in f.GATE],ignore_index=True)
            path=a.output/'private'/f'gate_{name}.joblib';obj=cached(a,path)
            if obj is None:
                prob,models,fold=f.gates_cv(a,g,meta);obj={'prob':prob,'models':models,'fold':fold,'meta':meta};save(a,path,obj)
            need(obj['meta']==meta,'gate meta changed')
            rr=[];gg=[]
            for gate in f.GATES:
                oof=g.assign(rejector_score=obj['prob'][gate],fold=obj['fold'])
                picked,grid=f.search_oof(oof,rep,k,gate);gg.append({**grid,'subset':subset})
                cf={z:frames[z].assign(rejector_score=f.gate_prob(a,frames[z],meta,gate,obj['models'][gate])) for z in f.CAL}
                for key,p,om in picked:
                    cm=f.evals(cf,p);ok=bool(key[0] and all(x['pass'] for x in cm.values()))
                    rr.append({**p,'subset':subset,'pass':ok,'oof_json':json.dumps(om,sort_keys=True),'cal_json':json.dumps(cm,sort_keys=True)})
                log('GRID',name,gate,grid['grid'],grid['oof_pass'])
            j={'manifest':a.msha,'rows':rr,'grades':gg};e.atomic(done,j);del frames,meta,g,obj;gc.collect()
        rows+=j['rows'];grades+=j['grades']
        for r in j['rows']:
            om=json.loads(r['oof_json']);cm=json.loads(r['cal_json'])
            quality=min(e.qmetric(om),e.qmetric(cm))
            # Largest conservative projected lower PPV diagnostic as tiebreaker,
            # not a claim of simultaneous coverage; maximize accepted correct.
            bound=min(x['shift']['ppv_bound_diagnostic']['0.05'] for x in [*om.values(),*cm.values()])
            score=(r['pass'],cm['LATE_CAL']['correct'] if r['pass'] else quality,bound,quality)
            if winner is None or score>winner[0]:winner=(score,r)
        b.save_tsv(a.output/'experimentos.tsv',rows);b.save_tsv(a.output/'grade.tsv',grades)
        e.atomic(a.output/'progress.json',{'completed_configs':len({(r['representation'],r['subset'],r['rank']) for r in rows}),'total_configs':len(configs),'winner':winner[1]})
        log('DEV_PROGRESS',name,'best',winner[1]['representation'],winner[1]['subset'],winner[1]['rank'],winner[1]['pass'])
    return winner[1],len(rows)
def frozen_test(a,winner,plans,svd,inv):
    # Never use the known V4F test as an independent test. The fresh
    # sample was reserved, checked and excluded before any V4G fitting.
    r=inv['fresh_late']
    if not winner['pass']:return {'status':'NO_DEV_POLICY','test_consumed':False,**r}
    if min(r['known_possible'],r['unknown_possible'])<400:
        return {'status':'NO_SUFFICIENT_FRESH_LATE','test_consumed':False,**r}
    base=a.output/'private';idx=e.loadj(base/'rank_index.json');b.verify(idx['files'])
    rep,subset,k=(winner[x] for x in ('representation','subset','rank'))
    name=f'{rep}_{subset}_{k}';gate=winner['gate']
    obj=cached(a,base/f'gate_{name}.joblib')
    cols=idx['cols'];rawcols=[x for x in cols if rep=='SVD' or x not in f.SV]
    fullidx=[cols.index(x) for x in rawcols];ix=[fullidx.index(i) for i in idx['selection'][rep][subset]]
    kinds=('RF','ET','HGB') if k=='ENS' else (k,)
    models=[cached(a,base/f'rank_{rep}_{subset}_{kk}.joblib') for kk in kinds]
    need(obj is not None and all(m is not None for m in models),'frozen models missing')
    adapter=Adapter(models,ix);pl=dict(plans['LATE_CAL'],split='TEST')
    side=f.sidecars(a,pl);held=Path(inv['held']);sample=base/'fresh_late.parquet'
    results=[];db=connect(a,a.output/'spill')
    try:
        for i in range((r['groups']+a.chunk-1)//a.chunk):
            name=f'FRESH_LATE_{i:02d}';out=base/'test'/name;out.mkdir(parents=True,exist_ok=True,mode=0o700)
            sp=out/'sample.parquet';mark=sp.with_suffix('.json')
            if mark.exists():
                j=e.loadj(mark);need(j['manifest']==a.msha and j['stat']==st(sp),'fresh shard changed')
            else:
                b.copy(db,sp,f"""SELECT eid,ref FROM {b.pq([sample])}
                    ORDER BY hash('v4g_fresh_shard:'||ref),ref LIMIT {a.chunk} OFFSET {i*a.chunk}""")
                e.atomic(mark,{'manifest':a.msha,'stat':st(sp)})
            n=db.execute(f'SELECT count(*) FROM {b.pq([sp])}').fetchone()[0]
            block=pair_block(a,pl,sp,held,out/'v3',out/'v4',side,n,False)
            p,t,_=f.load_block(a,db,name,block,pl,svd)
            t0,meta=f.score_frame(a,p,t,rawcols,adapter)
            if k=='ENS':
                ixr=t0.set_index('eid');votes=np.zeros(len(ixr),np.int8)
                for m in models:
                    q,_=f.score_frame(a,p,t,rawcols,Adapter([m],ix));q=q.set_index('eid').reindex(ixr.index)
                    votes+=(ixr.best_ref.notna()&ixr.best_ref.eq(q.best_ref).fillna(False)).to_numpy(np.int8)
                ixr['rank_agree']=votes;t0=ixr.reset_index();meta=meta+['rank_agree']
            need(meta==obj['meta'],'frozen meta mismatch')
            t0['rejector_score']=f.gate_prob(a,t0,meta,gate,obj['models'][gate]);results.append(t0);del p,t,t0;gc.collect()
    finally:db.close()
    t=pd.concat(results,ignore_index=True);need(t.truth.is_unique and len(t)==r['groups'],'fresh TEST grain')
    m=e.Eval(t).metrics(f.accept(t,winner))
    return {'status':'PASS' if m['pass'] else 'FAIL','test_consumed':True,'production_authorized':False,'metrics':m,**r}
def selftest():
    # Verify source-independent hash roles, feature adapter and writable mask.
    c=duckdb.connect();x=c.execute(f"SELECT {bucket('i::VARCHAR')} k FROM range(10000) t(i)").fetchdf().k
    need((x.between(0,99)).all() and all(((x>=lo)&(x<hi)).sum()>500 for lo,hi in PART.values()),'split')
    rng=np.random.default_rng(4);X=rng.normal(size=(800,5)).astype('float32');y=(X[:,2]>0).astype(int)
    m=ExtraTreesClassifier(n_estimators=10,random_state=1).fit(X[:,[2,0]],y)
    need(np.array_equal(Adapter([m],[2,0]).predict_proba(X).argmax(1),y),'adapter')
    c.close();log('SELFTEST_OK V4G')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',default='/dados/abertos/suslabx');ap.add_argument('--output',type=Path)
    ap.add_argument('--memory',default='24GB');ap.add_argument('--ml-threads',type=int,default=6);ap.add_argument('--sql-threads',type=int,default=2)
    ap.add_argument('--fit-groups',type=int,default=60000);ap.add_argument('--gate-groups',type=int,default=100000);ap.add_argument('--cal-groups',type=int,default=120000)
    ap.add_argument('--chunk',type=int,default=25000);ap.add_argument('--negatives',type=int,default=16)
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--inventory-only',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify();need(sha(f.__file__)==PIN,'V4F module')
    if a.self_test:selftest();return
    need(a.output and 1<=a.ml_threads<=16 and 1<=a.sql_threads<=4 and 5000<=a.chunk<=40000 and
         all(800<=x<=250000 for x in (a.fit_groups,a.gate_groups,a.cal_groups)) and 2<=a.negatives<=32,'configuration')
    root=Path(a.lake_root)/'state'/'identity'
    for k,n in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),
                ('v4b','pid_v4b_dev_20261218'),('v4c','pid_v4c_dev_20261220'),('v4d','pid_v4d_20261220'),
                ('v4e','pid_v4e_20261221'),('v4f','pid_v4f_20261221')]:setattr(a,k,root/n)
    need(all(a.output.resolve()!=getattr(a,k).resolve() for k in ('v2','v3','v4b','v4c','v4d','v4e','v4f')),'new output required')
    j=e.loadj(a.v4f/'status.json');need(j['status']=='V4F_COMPLETE' and j['production_assignments']==0 and j['test']['status']=='FAIL','V4F status')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    (a.output/'private').mkdir(exist_ok=True,mode=0o700)
    with (a.v4f/'.lock').open('rb') as old,(a.output/'.lock').open('a') as lock:
        fcntl.flock(old,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        plans=setup(a);hist=history(a)
        fp={'code':sha(__file__),'upstream':{k:sha(getattr(a,k)/'manifest.json') for k in ('v2','v3','v4b','v4c','v4d','v4e','v4f')},
            'v4f_status':sha(a.v4f/'status.json'),'freeze':sha(a.v4d/'freeze.json'),
            'plans':plans,'fit_groups':a.fit_groups,'gate_groups':a.gate_groups,'cal_groups':a.cal_groups,'chunk':a.chunk,
            'negatives':a.negatives,'ml_threads':a.ml_threads,'sql_threads':a.sql_threads,'memory':a.memory,
            'duckdb':duckdb.__version__,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==fp,'manifest changed')
        else:e.atomic(p,fp)
        a.msha=sha(p);b.connect=connect
        inv=inventory(a,plans,hist)
        if a.inventory_only:return
        blocks=build(a,plans,hist,inv);svd=fit_svd(a,blocks,plans)
        winner,n=run_dev(a,blocks,plans,svd)
        freeze=a.output/'freeze.json'
        fp0={'manifest':a.msha,'winner':winner,'experiments':n,'fresh_sample':st(a.output/'private'/'fresh_late.parquet'),
             'rank_index':sha(a.output/'private'/'rank_index.json'),'gate_sha':sha(a.output/'private'/('gate_'+winner['representation']+'_'+winner['subset']+'_'+winner['rank']+'.joblib')),
             'svd_sha':sha(a.output/'private'/'svd.joblib')}
        if freeze.exists():need(e.loadj(freeze)==fp0,'frozen policy changed')
        else:e.atomic(freeze,fp0)
        result_path=a.output/'test_result.json'
        if result_path.exists():
            r=e.loadj(result_path);need(r['freeze']==sha(freeze),'test freeze mismatch');result=r['result']
        else:
            result=frozen_test(a,winner,plans,svd,inv);e.atomic(result_path,{'freeze':sha(freeze),'result':result})
        e.atomic(a.output/'status.json',{'status':'V4G_COMPLETE','production_assignments':0,'test':result,
            'independent_test_required':result['status']!='PASS','fresh_late':inv['fresh_late'],'samples':inv['summary'],'experiments':n,
            'winner':winner,'warning':'SP AM only; all previous tests consumed as development information; reserved hash bucket excluded from development anchors. No production authorization.'})
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
