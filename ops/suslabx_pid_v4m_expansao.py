#!/usr/bin/env python3
"""V4M: frozen V4L transfer audit on additional SP AM DEV groups.
No fit, no threshold search, no production or reserve scoring. The existing
hold_all list is used only as an exclusion filter. All individual data private.
Replay LATE_CAL from final weights before scoring any additional group.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[key]='1'
import argparse,contextlib,fcntl,gc,json,re,shutil,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np,pandas as pd
import suslabx_pid_v4l_seletor as l
k=l.k;j=l.j;h=l.h;g=l.g;f=l.f;e=l.e;b=l.b;d=e.d
need=l.need;sha=l.sha;log=l.log
L_PIN='bd01d4fef9151d5249a67cf026a270daf3d6f7fe7b28a896a0b659e52bbadc8a'
VIEWS=h.CONFIGS
def model_source(a,v):
    return {'g':a.gg,'j':a.jj,'k':a.kk,'l':a.ll}[v]
def model_path(a,v,name):
    return getattr(a,'v4'+v)/'private'/name
def load(a,v,name):
    p=model_path(a,v,name);mark=p.with_suffix('.json')
    need(str(mark) in a.model_markers and sha(mark)==a.model_markers[str(mark)],'frozen marker changed '+name)
    obj=g.cached(model_source(a,v),p);need(obj is not None,'missing model '+name)
    return obj
def model_for(sid):
    return ('k' if '__K_' in sid else 'j',sid+'_model.joblib')
def dependencies(sid,jobs):
    kind,arg=jobs[sid]
    if kind=='FIT':return {sid}
    if kind=='HEUR':return set()
    if kind=='REUSE':return dependencies(arg,jobs)
    if kind=='ENS':return set().union(*(dependencies(x,jobs) for x in arg[0]))
    raise ValueError(kind)
def freeze(a,js,ks,ls):
    jobs={sid:(kind,arg) for sid,kind,arg in e.loadj(a.v4l/'manifest.json')['jobs']}
    jp=js['winner'];kp=ks['winner']['policy_chain'];lp=ls['winner']['policy_chain']
    files={('g','svd.joblib')}
    for v in VIEWS:
        rep,sub,rank=v.split('_');kinds=('RF','ET','HGB') if rank=='ENS' else (rank,)
        files.update(('g',f'rank_{rep}_{sub}_{x}.joblib') for x in kinds)
        files.add(('g',f'gate_{v}.joblib'))
    for p in ([jp['policy']] if jp['type']!='V4H_FROZEN' else [])+kp:
        if p['gate']=='NEW':files.add(model_for(p['experiment']))
    for p in lp:
        files.update(('l',sid+'_model.joblib') for sid in dependencies(p['experiment'],jobs))
    a.model_markers={}
    for v,name in sorted(files):
        p=model_path(a,v,name);mark=p.with_suffix('.json')
        need(p.is_file() and mark.is_file(),'missing frozen model '+name)
        x=e.loadj(mark);need(x['manifest']==model_source(a,v).msha,'model provenance')
        a.model_markers[str(mark)]=sha(mark)
    return dict(h=a.base['policy'],j=jp,k=kp,l=lp,jobs=jobs)
def aligned(full,meta,z):
    canonical=full['SVD_ALL_RF'][['eid','truth','known','unknown_reason']].reset_index(drop=True)
    need(canonical.eid.is_unique and canonical.truth.is_unique,'sample grain')
    ts={v:full[v].iloc[j.align(full[v],canonical)].reset_index(drop=True) for v in VIEWS}
    rr={}
    for v in VIEWS:
        t=ts[v];r=t[[x for x in h.COLS if x in t]].copy()
        r['votes']=np.sum([j.same_ref(t.best_ref.to_numpy(),ts[n].best_ref.to_numpy()) for n in h.VOTERS],axis=0).astype(np.int8)
        for gate in f.GATES:r['p_'+gate]=t['p_'+gate].to_numpy()
        rr[v]={z:r}
    # Exactly the cross-view feature order used in J/K/L.
    cross=[];labels=[]
    for v in j.VIEWS:
        cols=[x for x in j.CROSS if x in ts[v]]
        labels.extend(['CROSS::'+v+'::'+x for x in cols]);cross.append(ts[v][cols].to_numpy(np.float32))
    return {z:canonical},ts,rr,np.column_stack(cross),labels
def matrix_j(ts,meta,name,view,cross,labels):
    names=[name] if view=='CROSS' else list(j.VIEWS)
    cols=[v+'::'+x for v in names for x in meta[v]];parts=[ts[v][meta[v]].to_numpy(np.float32) for v in names]
    if view=='CROSS':cols+=labels;parts+=[cross]
    refs={v:ts[v].best_ref.to_numpy() for v in j.VIEWS}
    bits=np.column_stack([j.same_ref(refs[name],refs[v]) for v in j.VIEWS]).astype(np.float32)
    nv=np.sum([pd.notna(refs[v]) for v in j.VIEWS],axis=0).astype(np.float32)
    parts += [bits,bits.sum(axis=1),nv]
    cols+=['AGREE::'+v for v in j.VIEWS]+['VOTES','N_VIEWS_WITH_CANDIDATE']
    return np.column_stack(parts).astype(np.float32,copy=False),cols
def set_threads(obj,a):
    for m in (obj['first'],obj['second']):
        if m is not None and hasattr(m,'n_jobs'):m.n_jobs=a.ml_threads
def infer(a,z,frame,meta,pol,folder):
    can,ts,rr,cross,labels=aligned(frame,meta,z);t0=can[z]
    # H union and J/K sequential complements preserve permanent conflict veto.
    pieces=[]
    for p in pol['h']:
        t=rr[p['config']][z]
        pieces.append((h.mask(t,p),t.best_ref.to_numpy(),t.top_correct.to_numpy(bool)))
    base=j.combine(pieces);pred={}
    def one(p):
        v=p['config'];t=rr[v][z];sid=p.get('experiment')
        if p['gate']=='NEW':
            if sid not in pred:
                source,name=model_for(sid);obj=load(a,source,name);spec=obj['experiment']
                need(spec[0]==v,'focal configuration')
                X,cols=matrix_j(ts,meta,v,spec[2],cross,labels);need(cols==obj['cols'],'J/K feature order')
                ok=t.best_ref.notna().to_numpy();pr=np.full(len(t),np.nan)
                set_threads(obj['model'],a)
                if ok.any():pr[ok]=j.predict(a,X[ok],obj['model'])
                pred[sid]=pr;del obj,X;gc.collect()
            t['p_NEW']=pred[sid]
        return t,k.accept(t,p)
    jp=pol['j']
    if jp['type']!='V4H_FROZEN':
        t,m=one(jp['policy'])
        if jp['type']=='COMPLEMENT':base=k.extend(base,t,m)
        elif jp['type']=='SINGLE':base=(m,t.best_ref.to_numpy(),t.top_correct.to_numpy(bool),np.zeros(len(t),bool))
        else:raise ValueError(jp['type'])
    for p in pol['k']:
        t,m=one(p);base=k.extend(base,t,m)
    kb=base
    del pred;gc.collect()
    # V4L candidate feature construction is shared with the training code.
    union=[]
    for v in l.VIEWS:
        for col in meta[v]:
            if col not in union:union.append(col)
    names=labels+['FOCAL::'+c for c in union]+[p+'::'+v for p in ('VIEW','MATCH','HARD_MATCH','PAIR','PAIR_MARGIN') for v in l.VIEWS]+['VOTES','HARD_SUPPORT','CROSS_REP']
    need(names==a.feature_names,'V4L feature order')
    def src(a0,path):
        for v in VIEWS:
            if path.name==f'score_{v}_{z}.joblib':return ts[v],meta[v]
        raise ValueError(path.name)
    folder.mkdir(exist_ok=True,parents=True,mode=0o700)
    ctx=SimpleNamespace(p=folder,msha=a.msha,v4g=a.v4g)
    with patch.object(h,'source',side_effect=src):
        cd=l.candidate_frame(ctx,z,can,rr,cross,meta,union)
    need(cd['X'].shape[1]==len(names),'candidate dimensions')
    scores={};jobs=pol['jobs']
    def score(sid):
        if sid in scores:return scores[sid]
        kind,arg=jobs[sid]
        if kind=='HEUR':r=cd['H'][:,l.HEURS.index(arg)]
        elif kind=='REUSE':r=score(arg)
        elif kind=='ENS':
            ids,how=arg;x=[score(s) for s in ids]
            r={'MEAN':lambda:np.mean(x,axis=0),'MIN':lambda:np.minimum.reduce(x),'MAX':lambda:np.maximum.reduce(x)}[how]()
        elif kind=='FIT':
            obj=load(a,'l',sid+'_model.joblib');need(list(obj['spec'])==list(arg),'L model configuration')
            set_threads(obj['model'],a);r=j.predict(a,cd['X'],obj['model']).astype(np.float32);del obj;gc.collect()
        else:raise ValueError(kind)
        scores[sid]=r;return r
    with patch.object(l,'ZS',(z,)):
        for p in pol['l']:
            t=l.select(can,{z:cd},{z:score(p['experiment'])})[z]
            base=k.extend(base,t,l.mask(t,p))
    out=t0.copy()
    for name,x in [('V4K',kb),('V4L',base)]:
        out[name+'_accepted']=x[0];out[name+'_correct']=x[2];out[name+'_conflict']=x[3]
    return out
def metrics(t):
    ret={}
    for label in ('V4K','V4L'):
        m=t[label+'_accepted'].to_numpy(bool);ok=t[label+'_correct'].to_numpy(bool)
        ret[label]=h.Counter(t.assign(top_correct=ok)).detail(m,ok)
    return ret
def replay(a,pol,ks,ls):
    z='LATE_CAL';root=a.p/'replay_late_cal';root.mkdir(exist_ok=True,mode=0o700)
    p=root/'result.joblib';t=g.cached(a,p)
    if t is None:
        full={};meta={}
        for v in VIEWS:
            r,m=g.cached(a.gg,a.v4g/'private'/f'score_{v}_{z}.joblib')
            obj=load(a,'g',f'gate_{v}.joblib');need(m==obj['meta'],'G gate meta order')
            for key,val in h.gate_parts(a,r,m,obj).items():r['p_'+key]=val
            full[v]=r;meta[v]=m;del obj;gc.collect()
        t=infer(a,z,full,meta,pol,root);g.save(a,p,t)
    mm=metrics(t)
    for label,s in [('V4K',ks),('V4L',ls)]:
        need(mm[label]==s['winner']['metrics'][z],f'{label} final-weight replay mismatch')
    e.atomic(a.output/'replay.json',dict(status='PASS',scenario=z,metrics=mm))
    log('REPLAY_OK',z,mm['V4K']['correct'],mm['V4L']['correct'])
    return mm
def sample(a,plans,hist,inv):
    db=g.connect(a,a.output/'spill');out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    held=Path(inv['held']);prev=[Path(p) for ps in inv['samples'].values() for p in ps]
    # The prior hold_all set is used strictly as an anti-join, never scored.
    artifacts={x[0]:x for x in inv['artifacts']}
    b.verify([artifacts[str(p)] for p in prev+[held]])
    samples={};rows=[]
    try:
        db.execute('CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM '+b.pq(prev+[held])+' WHERE ref IS NOT NULL')
        for z in a.scenarios:
            pl=plans[z];_,tar,_,ta=g.pathset(a,pl,hist);lo,hi=g.PART[g.ROLE[z]]
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS
            SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(ta)} g USING(ref)
              WHERE g.ok AND {g.bucket('t.ref')} BETWEEN {lo} AND {hi-1}
              AND NOT EXISTS(SELECT 1 FROM excluded x WHERE x.ref=t.ref)
              QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4g_ep:'||t.eid),t.eid)=1""")
            avail=int(db.execute('SELECT count(*) FROM elig').fetchone()[0]);n=min(avail,a.groups)
            if n==0:rows.append(dict(scenario=z,eligible=avail,selected=0,shards=0));samples[z]=[];continue
            paths=[]
            for i in range((n+a.chunk-1)//a.chunk):
                p=out/f'{z}_{i:03d}.parquet';q=f"SELECT eid,ref FROM elig ORDER BY hash('v4m_frozen:{z}:'||ref),ref LIMIT {min(a.chunk,n-i*a.chunk)} OFFSET {i*a.chunk}"
                mark=p.with_suffix('.json')
                if mark.exists():
                    r=e.loadj(mark);need(r['manifest']==a.msha and r['stat']==b.stat(p),'sample checkpoint')
                    need(db.execute(f"SELECT count(*) FROM (({q}) EXCEPT ALL SELECT * FROM {b.pq([p])})").fetchone()[0]==0,'sample changed')
                else:
                    b.copy(db,p,q);e.atomic(mark,dict(manifest=a.msha,stat=b.stat(p)))
                paths.append(p)
            need(db.execute(f'SELECT count(*) FROM {b.pq(paths)} JOIN excluded USING(ref)').fetchone()[0]==0,'sample overlap')
            need(db.execute(f'SELECT count(*),count(DISTINCT ref) FROM {b.pq(paths)}').fetchone()==(n,n),'sample counts')
            db.execute(f'INSERT INTO excluded SELECT ref FROM {b.pq(paths)}')
            samples[z]=paths;rows.append(dict(scenario=z,eligible=avail,selected=n,shards=len(paths)))
            log('NEW_SAMPLE',z,n,'/',avail)
    finally:db.close()
    b.save_tsv(a.output/'amostragem.tsv',rows)
    return samples,held
def rank_frames(a,p,t,fs,idx):
    cols=idx['cols'];need(fs+f.SV==cols,'pair feature order')
    full={};meta={}
    for v in VIEWS:
        rep,sub,rank=v.split('_');rawcols=[x for x in cols if rep=='SVD' or x not in f.SV]
        fullidx=[cols.index(x) for x in rawcols];ix=[fullidx.index(i) for i in idx['selection'][rep][sub]]
        kinds=('RF','ET','HGB') if rank=='ENS' else (rank,)
        models=[load(a,'g',f'rank_{rep}_{sub}_{x}.joblib') for x in kinds]
        for m in models:
            if hasattr(m,'n_jobs'):m.n_jobs=a.ml_threads
        r,m=f.score_frame(a,p,t,rawcols,g.Adapter(models,ix))
        if rank=='ENS':
            ii=r.set_index('eid');votes=np.zeros(len(ii),np.int8)
            for model in models:
                q,_=f.score_frame(a,p,t,rawcols,g.Adapter([model],ix));q=q.set_index('eid').reindex(ii.index)
                votes+=(ii.best_ref.notna()&ii.best_ref.eq(q.best_ref).fillna(False)).to_numpy(np.int8)
            ii['rank_agree']=votes;r=ii.reset_index();m=m+['rank_agree']
        obj=load(a,'g',f'gate_{v}.joblib');need(m==obj['meta'],'G gate meta order')
        for key,val in h.gate_parts(a,r,m,obj).items():r['p_'+key]=val
        full[v]=r;meta[v]=m;del models,obj;gc.collect()
    return full,meta
def evaluate(a,plans,hist,samples,held,pol,svd,idx):
    db=g.connect(a,a.output/'spill');results={};shards=[];stop=False
    original=b.checked;original_paths=d.paths
    def checked(run,p):
        if str(p) in hist[2]:need(b.stat(p)==hist[2][str(p)],'history changed');return hist[2][str(p)]
        return original(run,p)
    def paths(a,p):
        return g.pathset(a,p,hist) if p['target']==e.HIST else original_paths(a,p)
    try:
        for z,ps in samples.items():
            results[z]=[];pl=plans[z];side=f.sidecars(a,pl)
            for i,sp in enumerate(ps):
                name=f'{z}_M{i:03d}';folder=a.p/'blocks'/name;folder.mkdir(parents=True,exist_ok=True,mode=0o700)
                out=folder/'result.joblib';t0=g.cached(a,out);start=time.monotonic()
                if t0 is None:
                    if time.monotonic()-a.start>=a.budget_min*60:stop=True;break
                    n=int(db.execute(f'SELECT count(*) FROM {b.pq([sp])}').fetchone()[0])
                    with patch.object(b,'checked',side_effect=checked),patch.object(d,'paths',side_effect=paths):
                        block=g.pair_block(a,pl,sp,held,folder/'v3',folder/'v4',side,n,True)
                        p,t,fs=f.load_block(a,db,name,block,pl,svd)
                    full,meta=rank_frames(a,p,t,fs,idx);del p,t;gc.collect()
                    t0=infer(a,z,full,meta,pol,folder);need(len(t0)==n,'shard group count')
                    g.save(a,out,t0);del full,meta;gc.collect()
                results[z].append(t0);m=metrics(t0)
                shards.append(dict(scenario=z,shard=i,groups=len(t0),seconds=round(time.monotonic()-start,2),
                    k_correct=m['V4K']['correct'],k_wrong=m['V4K']['accepted']-m['V4K']['correct'],
                    l_correct=m['V4L']['correct'],l_wrong=m['V4L']['accepted']-m['V4L']['correct'],
                    l_unknown_wrong=m['V4L']['shift']['unknown_wrong']))
                b.save_tsv(a.output/'shards.tsv',shards);report(a,results,'V4M_RUNNING')
                log('SHARD',z,i,len(t0),shards[-1]['l_correct'],shards[-1]['l_wrong'])
            if stop:break
    finally:db.close()
    return results,stop
def report(a,results,status):
    allm={};rows=[];prev=[]
    for z,ts in results.items():
        if not ts:continue
        t=pd.concat(ts,ignore_index=True);need(t.truth.is_unique,'duplicate additional group')
        mm=metrics(t);allm[z]=mm
        for label,m in mm.items():
            rows.append(dict(scenario=z,model=label,groups=len(t),known=m['known'],accepted=m['accepted'],
                correct=m['correct'],wrong=m['accepted']-m['correct'],precision=m['precision'],
                recall=m['recall_known'],precision_ci95_lower=m['group_ci95_lower'],
                unknown_groups=m['shift']['unknown_groups'],unknown_wrong=m['shift']['unknown_wrong'],
                pass_existing_dev_gate=m['pass'] and m['shift']['unknown_wrong']==0))
            prev.extend(k.diag({z:m},label))
    b.save_tsv(a.output/'metricas.tsv',rows);b.save_tsv(a.output/'prevalencias.tsv',prev)
    e.atomic(a.output/'status.json',dict(status=status,scope='SP AM EXPANDED DEV',elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        production_assignments=0,test_consumed=False,independent_test_required=True,metrics=allm,
        warning='No model fit or policy change. Additional groups excluded from V4G-L samples and hold_all; earlier versions may have exposed them. Not independent homologation.'))
def selftest():
    # Same cross-input construction as the original J function.
    rng=np.random.default_rng(23);ts={v:pd.DataFrame({'best_ref':['r','s',None],'score':rng.random(3),'margin':rng.random(3)}) for v in VIEWS}
    meta={v:['score','margin'] for v in VIEWS};c=np.ones((3,2),np.float32)
    X,cols=matrix_j(ts,meta,VIEWS[0],'CROSS',c,['C1','C2'])
    need(X.shape==(3,12) and len(cols)==12 and X[2,-1]==0,'matrix')
    X,cols=matrix_j(ts,meta,VIEWS[0],'FULL',c,['C1','C2'])
    need(X.shape==(3,20),'full matrix')
    jobs={'f':('FIT',[]),'h':('HEUR','A'),'e':('ENS',(['f','h'],'MIN')),'r':('REUSE','e')}
    need(dependencies('r',jobs)=={'f'},'ensemble provenance')
    log('SELFTEST_OK V4M: matrix order and frozen ensemble dependencies')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output',type=Path,required=False);ap.add_argument('--groups',type=int,default=20000)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--scenarios',nargs='+',choices=('CAL','GATE','HIST','BRIDGE'),default=['CAL'])
    ap.add_argument('--budget-min',type=int,default=120);ap.add_argument('--memory',default='22GB')
    ap.add_argument('--ml-threads',type=int,default=10);ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--inventory-only',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(f.__file__)==h.F_PIN and sha(g.__file__)==h.G_PIN and sha(h.__file__)==j.H_PIN and sha(j.__file__)==k.J_PIN and sha(k.__file__)==l.K_PIN and sha(l.__file__)==L_PIN,'code pin')
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:selftest();return
    need(a.output and 800<=a.groups<=250000 and 5000<=a.chunk<=25000 and 1<=a.ml_threads<=10 and 1<=a.sql_threads<=2 and len(set(a.scenarios))==len(a.scenarios),'args')
    root=Path('/dados/abertos/suslabx/state/identity')
    for key,name in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),('v4b','pid_v4b_dev_20261218'),
         ('v4c','pid_v4c_dev_20261220'),('v4d','pid_v4d_20261220'),('v4e','pid_v4e_20261221'),('v4f','pid_v4f_20261221'),
         ('v4g','pid_v4g_20261222'),('v4h','pid_v4h_20261223'),('v4j','pid_v4j_20261223'),('v4k','pid_v4k_20261223'),('v4l','pid_v4l_20261223')]:setattr(a,key,root/name)
    parents=[a.v4g,a.v4h,a.v4j,a.v4k,a.v4l]
    need(all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in parents+[a.v2,a.v3,a.v4b,a.v4c,a.v4d,a.v4e,a.v4f]),'output must be new')
    a.start=time.monotonic();a.output.mkdir(parents=True,exist_ok=True,mode=0o700);a.p=a.output/'private';a.p.mkdir(exist_ok=True,mode=0o700)
    with contextlib.ExitStack() as stack:
        for p in parents+[a.output]:
            fd=stack.enter_context((p/'.lock').open('a' if p==a.output else 'rb'));fcntl.flock(fd,(fcntl.LOCK_EX if p==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        js,ks,pins=l.establish(a);ls=e.loadj(a.v4l/'status.json');lm=e.loadj(a.v4l/'manifest.json')
        need(lm['code']==L_PIN and lm['parents']==pins and ls['status']=='V4L_COMPLETE' and ls['production_assignments']==0 and not ls['test_consumed'],'L provenance')
        a.gg=SimpleNamespace(msha=a.gsha);a.ll=SimpleNamespace(msha=sha(a.v4l/'manifest.json'));a.feature_names=pd.read_csv(a.v4l/'atributos.tsv',sep='\t').name.tolist()
        pol=freeze(a,js,ks,ls)
        inv=e.loadj(a.v4g/'private'/'inventory.json');need(inv['manifest']==a.gsha,'inventory provenance')
        plans=g.setup(a);hist=g.history(a);need(plans==e.loadj(a.v4g/'manifest.json')['plans'],'plan changed')
        fp=dict(code=sha(__file__),parents=pins,l=a.ll.msha,l_status=sha(a.v4l/'status.json'),inventory=sha(a.v4g/'private'/'inventory.json'),
            models=a.model_markers,policies=pol,feature_names=a.feature_names,groups=a.groups,chunk=a.chunk,scenarios=a.scenarios,
            memory=a.memory,sql_threads=a.sql_threads,ml_threads=a.ml_threads)
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==json.loads(json.dumps(fp)),'manifest changed')
        else:e.atomic(p,fp)
        a.msha=sha(p);b.connect=g.connect
        report(a,{},'V4M_PREPARED')
        samples,held=sample(a,plans,hist,inv)
        if a.inventory_only:report(a,{},'V4M_INVENTORY');return
        replay(a,pol,ks,ls)
        svd=load(a,'g','svd.joblib');dst=a.p/'svd.joblib'
        if not dst.exists():shutil.copyfile(model_path(a,'g','svd.joblib'),dst)
        need(sha(dst)==sha(model_path(a,'g','svd.joblib')),'copied SVD changed')
        idx=e.loadj(a.v4g/'private'/'rank_index.json');need(idx['manifest']==a.gsha,'rank index');b.verify(idx['files'])
        rr,stop=evaluate(a,plans,hist,samples,held,pol,svd,idx)
        report(a,rr,'V4M_BUDGET_STOP' if stop else 'V4M_COMPLETE')
if __name__=='__main__':main()
