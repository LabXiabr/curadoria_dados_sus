#!/usr/bin/env python3
"""V5D.5: score the full new SP development sample from V5D.3.
Bureta: frozen SHAMAM two-route retrieval with bounded shards.
Pipeta: frozen V5B legacy rankers on numeric-only, locally reindexed pairs.
GATE grouped 5-fold; all policies frozen before CAL evaluation. No TEST,
production, raw identifier export or join of real identities.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,contextlib,gc,json,time,tarfile
from pathlib import Path
import numpy as np
import pandas as pd
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d4_veto as j
o=j.o;h=o.h;d=o.d;b=o.b;v=o.v;t=o.t;d5=o.d5
need=o.need;sha=o.sha;read=o.read;atomic=o.atomic;log=o.log;pq=d.pq;q=d.q
identity=o.identity
SOURCE=Path('/var/tmp/erlen_v5d3_sp_ferre')
EXPORT=Path('/var/tmp/erlen_v5d5_sp_export_ferre')
SP_OLD=d.ROOT/'pid_v5d_20261228/SP'
PIN3='b146416ad5b91fd659a0c147e59c62ecf14fa72b56585e8352100e9d64b9b9f2'
PIN4='4127ad0ba72e52b82debc549f1b8401a2e3e485c9470d01c55abdf7e1fddfedf'
CONFIGS=('DIRECT','HGB_OPEN','NATIVE_HGB','HARD_HGB','HARD_ET')
ROLES=('GATE','CAL')
TARGET_FIELDS=('known','unknown_reason','ncand','cep_n','union_n','cep_target_n')
def guard(a):h.guard(a)
def status(a,s,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=s,uf='SP',mode=a.mode,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
       scope='NEW_DEV_ONLY',production_assignments=0,test_consumed=False,independent_test_required=True,**a.progress))
def sources():
    r=read(SOURCE/'status.json');m=read(SOURCE/'manifest.json')
    need(r['status']=='V5D3_COMPLETE' and not r['test_consumed'] and r['people_done']==r['planned_people'] and m['code']==PIN3,'V5D3 incomplete')
    need(m['packages']==d5.versions(),'V5D3 package versions')
    blocks=[]
    for role in ROLES:
        for folder in sorted((SOURCE/'private').glob(role+'_*')):
            if not folder.is_dir():continue
            meta=read(folder/'features.json');mark=read(folder/'complete.json');fp=mark['fingerprint']
            need(fp['parent']==sha(SOURCE/'manifest.json') and fp['role']==role and meta['role']==role and meta['block']==fp['block'],'block provenance')
            need(v.done(folder/'complete.json',fp),'block checkpoint')
            blocks.append(dict(role=role,block=fp['block'],people=fp['n'],folder=folder,base=meta['features'],mark=sha(folder/'complete.json')))
    need(len(blocks)==r['completed'] and sum(z['people'] for z in blocks)==r['people_done'],'source block inventory')
    return blocks
def pcmap(cids):
    return tuple(sorted({b.o.CID_MAP[k] for k in cids if k in b.o.CID_MAP})) if cids is not None and not isinstance(cids,float) else ()
def fs_names(base):return list(base)+['v3_present']+['v3_'+k for k in b.d.EXTRA]
def paths(z):
    f=z['folder'];return f/'cep/features.parquet',f/'cep/targets.parquet',f/'v3/pairs.parquet'
def filecheck(p):
    return dict(size=p.stat().st_size,sha256=sha(p))
def export_pairs(a,blocks):
    """Reindex within separate role/block; never copy hashes, CID tokens,
    raw profiles, candidate IDs, masks, or private source files."""
    root=b.safe_dir(EXPORT)
    fp=dict(code=sha(__file__),source=sha(SOURCE/'manifest.json'),marks={f"{x['role']}_{x['block']:03d}":x['mark'] for x in blocks},packages=d5.versions())
    d.bind(root/'manifest.json',fp)
    db=b.con(a,memory='8GB',threads=1);records={}
    try:
        for z in blocks:
            guard(a);key=f"{z['role']}_{z['block']:03d}";folder=b.safe_dir(root/key)
            f,tar,vp=paths(z);mark=folder/'complete.json'
            if mark.exists():
                rec=read(mark);need(rec['fingerprint']==fp and all(filecheck(folder/n)==x for n,x in rec['files'].items()),'export checkpoint')
            else:
                base=z['base'];names=fs_names(base);t.safe_features(names)
                cols=','.join('f.'+d5.quote_col(k) for k in base)
                vcols=','.join(f'coalesce(try_cast(v.{k} AS DOUBLE),-1.) v3_{k}' for k in b.d.EXTRA)
                db.execute('DROP TABLE IF EXISTS chosen').fetchall()
                db.execute(f"""CREATE TEMP TABLE chosen AS SELECT eid,truth,known,unknown_reason,ncand,cep_n,union_n,cep_target_n,cids,
                       row_number() OVER(ORDER BY eid)::BIGINT gid FROM {pq([tar])}""").fetchall()
                T=db.execute('SELECT gid,cids FROM chosen ORDER BY gid').fetchdf()
                need(len(T)==z['people'],'export target size');T['pcdts']=T.cids.map(lambda x:list(pcmap(x)));T=T.drop(columns='cids')
                db.register('pcmap0',T)
                try:v.copy(db,folder/'targets.parquet','SELECT c.gid,'+','.join('c.'+k for k in TARGET_FIELDS)+',p.pcdts FROM chosen c JOIN pcmap0 p USING(gid)')
                finally:db.unregister('pcmap0')
                sql=f"""SELECT c.gid,row_number() OVER(PARTITION BY c.gid ORDER BY f.ref)::BIGINT ord,CAST(f.y AS INTEGER) y,{cols},
                       (v.ref IS NOT NULL)::INTEGER v3_present,{vcols}
                       FROM {pq([f])} f JOIN chosen c USING(eid)
                       LEFT JOIN {pq([vp])} v ON f.eid=v.eid AND f.ref=v.ref
                       WHERE hash('v4g_person_20261222:'||f.ref)%100<90"""
                v.copy(db,folder/'pairs.parquet',sql)
                k,nu,bad=db.execute(f"""SELECT count(*),count(DISTINCT (p.gid,p.ord)),
                     count(*) FILTER(WHERE p.y NOT IN (0,1) OR (p.y=1 AND NOT c.known))
                     FROM {pq([folder/'pairs.parquet'])} p JOIN chosen c USING(gid)""").fetchall()[0]
                need(k==nu and bad==0 and k==db.execute(f'SELECT count(*) FROM {pq([f])}').fetchall()[0][0],'export pair contract')
                desc=db.execute(f'DESCRIBE SELECT * FROM {pq([folder / "pairs.parquet"])}').fetchall()
                need([x[0] for x in desc]==['gid','ord','y',*names] and all(any(x[1].upper().startswith(k) for k in ('INT','BIGINT','SMALLINT','TINYINT','HUGEINT','UINTEGER','UBIGINT','DOUBLE','FLOAT','DECIMAL','REAL','BOOLEAN','UTINYINT','USMALLINT')) for x in desc),'numeric-only transfer schema')
                rec=dict(fingerprint=fp,files={n:filecheck(folder/n) for n in ('pairs.parquet','targets.parquet')},
                         role=z['role'],block=z['block'],people=z['people'],pairs=k,names=names)
                atomic(mark,rec)
            records[key]=rec;log('EXPORT_BLOCK',key,rec['people'],rec['pairs'])
        atomic(root/'bundle.json',dict(scope='SP_NEW_DEV_NUMERIC_REINDEXED_ONLY',production_assignments=0,test_consumed=False,
            source=fp,blocks=records,people=sum(x['people'] for x in records.values())))
        log('EXPORT_COMPLETE',root,len(records))
    finally:db.close()
def verify_export():
    m=read(EXPORT/'bundle.json');need(m['scope']=='SP_NEW_DEV_NUMERIC_REINDEXED_ONLY' and not m['test_consumed'],'bundle scope')
    need(m['source']['code']==sha(__file__) and sum(x['people'] for x in m['blocks'].values())==m['people'],'bundle provenance')
    for key,z in m['blocks'].items():
        need(key==f"{z['role']}_{z['block']:03d}" and z['role'] in ROLES and z['fingerprint']==m['source'],'bundle block')
        need(set(z['files'])=={'pairs.parquet','targets.parquet'},'bundle file allowlist')
        t.safe_features(z['names'])
        for n,x in z['files'].items():
            p=EXPORT/key/n
            need(p.is_file() and not p.is_symlink() and p.stat().st_uid==os.getuid() and p.stat().st_mode&0o077==0 and filecheck(p)==x,'bundle integrity')
    return m
def legacy_context(a):
    m=verify_export();old=d5.WORK;prior=read(old/'manifest.json');_,freeze=d5.bundle_verify(d5.BUNDLE)
    need(prior['bundle_sha256']==sha(d5.BUNDLE/'bundle.json') and prior['versions']==d5.versions() and prior['code']==d.PIN_D and prior['v5b_code']==d.PIN_B,'V5B provenance')
    fp=read(old/'private/long/SP/manifest.json');folder=old/'private/long/SP'
    exp=dict(manifest=sha(old/'manifest.json'),uf='SP',freeze=sha(old/'private/bundle_index/freeze.json'),
             fit=prior['fit'],gate=prior['gate'],cal=prior['cal'],trees=prior['trees'])
    need(fp==exp and read(old/'private/bundle_index/freeze.json')==freeze,'V5B SP checkpoint manifest')
    exps={'HGB':'HGB_RAW','RF':'RF_RAW','ET':'ET_RAW','LAT':'HGB_LAT32'}
    models={}
    for k,e in exps.items():
        model=b.load_file(folder/(e+'_rank.joblib'),fp)
        if k=='LAT' and model is None:continue
        need(model is not None,'missing frozen '+e)
        if hasattr(model,'n_jobs'):model.n_jobs=a.ml_threads
        models[k]=model
    transform=b.load_file(folder/'transform.joblib',fp);need(transform is not None,'missing FIT transform')
    expected=fs_names(freeze['blocks']['SP']['FIT_A'][2])
    need(all(x['names']==expected for x in m['blocks'].values()),'legacy feature order')
    tracks=['LEGACY_HGB','LEGACY_ENS']+(['LEGACY_LAT_HGB'] if 'LAT' in models else [])
    provenance=dict(bundle=sha(EXPORT/'bundle.json'),old=fp,markers={p.name:sha(p) for p in folder.glob('*_rank.json')},transform=sha(folder/'transform.json'))
    return m,models,transform,tracks,provenance
def legacy_block(a,db,key,z,ctx):
    _,models,tr,tracks,_=ctx;folder=EXPORT/key;names=z['names']
    T=db.execute(f'SELECT * FROM {pq([folder/"targets.parquet"])} ORDER BY gid').fetchdf()
    P=db.execute(f'SELECT * FROM {pq([folder/"pairs.parquet"])} ORDER BY gid,ord').fetchdf()
    need(len(T)==z['people'] and len(P)==z['pairs'] and T.gid.is_unique and not P.duplicated(['gid','ord']).any(),'legacy input grain')
    ep=pd.Index(T.gid).get_indexer(P.gid);need((ep>=0).all(),'legacy target alignment')
    T['known']=T.known.astype(bool);T['pcdts']=T.pcdts.map(t.normalized_pc)
    T['eid']=T['truth']=key+':'+T.gid.astype(str);T['scenario']=z['role']+'_LONG'
    y=P.y.to_numpy(bool);need(not np.any(y&~T.known.to_numpy()[ep]),'label mismatch')
    px,pcn=t.pc_features(T);raw=np.nan_to_num(P[names].to_numpy(np.float32),nan=-1.,posinf=-1.,neginf=-1.)
    X=np.column_stack([raw,px[ep]]).astype(np.float32,copy=False);del P,raw,px;gc.collect()
    need(X.shape[1]==tr[0].n_features_in_,'legacy transform schema')
    D=dict(t=T,X=X,ep=ep,y=y,names=names+pcn,raw_n=len(names));scores={}
    for k,model in models.items():
        p=np.empty(len(y),np.float32)
        for lo in range(0,len(y),50000):
            guard(a);ii=slice(lo,lo+50000)
            with threadpool_limits(limits=a.ml_threads):p[ii]=model.predict_proba(b.rep(X[ii],'LAT32' if k=='LAT' else 'RAW',tr,len(names)))[:,1]
        scores[k]=p
    out={}
    for track in tracks:
        sc=scores if track!='LEGACY_LAT_HGB' else {**scores,'HGB':scores['LAT'],'LAT':scores['HGB']}
        out[track]=dict(T=T[['eid','truth','known','unknown_reason','scenario','pcdts']].copy(),top=o.compact(D,sc,track),stress=o.compact(D,sc,track,True))
    return out
def sham_context(a):
    a.uf='SP';a.old_output=SP_OLD
    load,old,priv=h.frozen_input(a)
    routes=read(SP_OLD/'LONG/freeze_dev.json')['selected_routes']
    need(len(routes)==2 and all(x in d.ROUTES for x in routes),'frozen routes')
    a.k=old['k'];reps=load('reps')
    models={}
    for k,e in [('HGB','SHAMAM_HGB'),('RF','SHAMAM_RF'),('ET','SHAMAM_ET'),('BASE','BASE_HGB')]:
        models[k]=load(e+'_model')
        if hasattr(models[k][1],'n_jobs'):models[k][1].n_jobs=a.ml_threads
    schema=pd.read_csv(SP_OLD/'LONG/SHAMAM_HGB_atributos.tsv',sep='\t').feature.tolist()
    prov=dict(old=old,markers={p.name:sha(p) for p in priv.glob('*_model.json')},reps=sha(priv/'reps.json'),routes=routes)
    return reps,models,routes,schema,prov
def shard_input(a,db,z,lo,hi,folder):
    f,tar,vp=paths(z);role=z['role'];sc=role+'_LONG'
    meta=folder/f'meta_{sc}.parquet';target=folder/f'targets_{sc}.parquet';mask=folder/f'mask_{sc}.parquet'
    # Preserve original mask of the entire V5D3 block for every shard.
    if not meta.exists():v.copy(db,meta,f'SELECT * FROM {pq([tar])} ORDER BY eid LIMIT {hi-lo} OFFSET {lo}')
    if not target.exists():v.copy(db,target,f'SELECT p.* FROM {pq([z["folder"]/"profile.parquet"])} p JOIN {pq([meta])} m ON p.id=m.eid')
    for link,src in [(mask,z['folder']/'mask.parquet'),(folder/'anchors.parquet',d.BUNDLE/'SP/LONG/anchors.parquet')]:
        if not link.exists():link.symlink_to(src)
        need(link.resolve()==src.resolve(),'shard source link')
    need(db.execute(f'SELECT count(*) FROM {pq([meta])}').fetchall()[0][0]==hi-lo,'shard size')
    return sc,dict(blocks={'SP':{sc:[str(f),str(tar),z['base'],str(vp)]}})
def sham_block(a,db,z,ctx,am,ga,lo,hi,folder):
    reps,models,routes,schema,_=ctx;sc,fr=shard_input(a,db,z,lo,hi,folder)
    # Only routes selected on original FIT; skips five unused routes while
    # keeping identical frozen union and feature values.
    with contextlib.ExitStack() as st:
        orig=d.ROUTES;d.ROUTES=tuple(routes);st.callback(setattr,d,'ROUTES',orig)
        D=d.pairs_for(a,db,folder,'SP',sc,reps,am,ga,fr,routes)
    need(D['names']==schema,'SHAMAM feature order')
    scores={}
    for k,model in models.items():
        exp={'HGB':'SHAMAM_HGB','RF':'SHAMAM_RF','ET':'SHAMAM_ET','BASE':'BASE_HGB'}[k]
        scores[k]=d.predict_rank(a,D,exp,model)
    T=D['t'][['eid','truth','known','unknown_reason','scenario','pcdts']].copy()
    out={tr:dict(T=T,top=o.compact(D,scores,tr),stress=o.compact(D,scores,tr,True)) for tr in ('SHAMAM_HGB','SHAMAM_ENS')}
    # All person-level files remain within private output. Export only counts.
    coverage=[r for r in D['rows'] if r['pcdt']=='ALL'];del D,scores;gc.collect()
    return out,coverage
def merge(parts,track):
    T=pd.concat([x[track]['T'] for x in parts],ignore_index=True)
    need(T.truth.is_unique and T.eid.is_unique,'expanded role duplicate')
    return dict(T=T,top={k:np.concatenate([x[track]['top'][k] for x in parts]) for k in parts[0][track]['top']},
                   stress={k:np.concatenate([x[track]['stress'][k] for x in parts]) for k in parts[0][track]['stress']})
def rank_phase(a,role,ctx,fp,blocks,tracks):
    parts=[];coverage=[];db=b.con(a,memory=a.memory,threads=1)
    am=ga=None;total=sum(z['people'] for z in blocks if z['role']==role);done=0
    try:
      for z in blocks:
        if z['role']!=role:continue
        k=f"{role}_{z['block']:03d}"
        step=z['people'] if a.mode=='legacy' else a.shard
        for lo in range(0,z['people'],step):
            hi=min(lo+step,z['people']);key=k+f'_{lo:06d}'
            path=a.private/(key+'.joblib');guard(a)
            status(a,'V5D5_RUNNING',stage='RANK_'+role,active=key,people_done=done,people_planned=total)
            record=b.load_file(path,fp)
            if record is None:
                if a.mode=='legacy':out=legacy_block(a,db,k,z,ctx);cov=[]
                else:
                    if ga is None:
                        anchor=d.BUNDLE/'SP/LONG/anchors.parquet';am=d.meta_frame(db,anchor)
                        log('ANCHOR_VECTORIZE',len(am))
                        with threadpool_limits(limits=a.ml_threads):ga=d.transform(ctx[0]['ALL'],d.docs(db,anchor))
                        need(ga[0].shape[0]==len(am),'anchor grain')
                    folder=b.safe_dir(a.private/key);out,cov=sham_block(a,db,z,ctx,am,ga,lo,hi,folder)
                record=dict(out=out,coverage=cov);b.checkpoint_file(path,record,fp)
            parts.append(record['out']);coverage.extend(dict(block=key,**r) for r in record['coverage'])
            need(all(len(record['out'][tr]['T'])==hi-lo for tr in tracks),'prediction block size')
            done+=hi-lo;log('RANK_DONE',role,key,done,'/',total)
            status(a,'V5D5_RUNNING',stage='RANK_'+role,active=key,people_done=done,people_planned=total)
            if coverage:v.save_tsv(a.output/('candidatos_'+role+'.tsv'),coverage)
      need(done==total and total>0,'role completeness')
    finally:db.close()
    del ga,am;gc.collect()
    out={tr:merge(parts,tr) for tr in tracks};del parts;gc.collect();return out
def worker(a):
    if a.mode=='legacy':
        ctx=legacy_context(a);blocks=list(ctx[0]['blocks'].values());tracks=ctx[3];prov=ctx[4]
    else:
        blocks=sources();ctx=sham_context(a);tracks=['SHAMAM_HGB','SHAMAM_ENS'];prov=ctx[4]
        prov['source']=sha(SOURCE/'manifest.json');prov['blocks']=[x['mark'] for x in blocks]
    fp=json.loads(json.dumps(dict(code=sha(__file__),mode=a.mode,provenance=prov,tracks=tracks,configs=CONFIGS,shard=a.shard,packages=d5.versions()),sort_keys=True))
    d.bind(a.output/'manifest.json',fp);a.private=b.safe_dir(a.output/'private')
    # GATE phase uses the newly expanded sample (one target/person).
    G=rank_phase(a,'GATE',ctx,fp,blocks,tracks)
    rows=[];front=[];sels=[];frozen={};sampling=[]
    for tr,obj in G.items():
        T=obj['T'];top=obj['top'];kn,na,ma=t.reasons(T)
        sampling.append(dict(phase='GATE',track=tr,groups=len(T),known=int(kn.sum()),natural_unknown=int(na.sum()),masked_unknown=int(ma.sum())))
        v.save_tsv(a.output/'amostragem.tsv',sampling)
        for cfg in CONFIGS:
            guard(a);name=tr+'__'+cfg;path=a.private/(name+'_gate.joblib')
            status(a,'V5D5_RUNNING',stage='GATE_OOF',active=name,experiments_done=len(frozen),experiments_planned=len(tracks)*len(CONFIGS))
            rec=b.load_file(path,fp)
            if rec is None:
                if cfg in ('DIRECT','HGB_OPEN'):p,m=o.oof(a,obj,cfg)
                else:p,m=j.oof(a,obj,obj['stress'],cfg)
                ps,fs=o.search(a,T,top,p);pols={'LONG':ps}
                mm,_=o.assess(T,top,p,'GATE',tr,cfg,pols)
                rec=dict(model=m,policies=pols,metrics=mm,frontiers=[dict(track=tr,variant=cfg,view='LONG',**x) for x in fs]);b.checkpoint_file(path,rec,fp)
            frozen[name]=rec['policies'];rows.extend(rec['metrics']);front.extend(rec['frontiers'])
            for tier,ps in rec['policies']['LONG'].items():sels.append(dict(track=tr,variant=cfg,tier=tier,policy=json.dumps(ps,sort_keys=True)))
            v.save_tsv(a.output/'metricas_gate.tsv',rows);v.save_tsv(a.output/'fronteiras.tsv',front);v.save_tsv(a.output/'seletores.tsv',sels)
            log('GATE_DONE',name,len(frozen));del rec;gc.collect()
    # All thresholds frozen and one leading policy by GATE only.
    gold=[r for r in rows if r['tier']=='GOLD' and r['criteria_pass']]
    screen=[r for r in rows if r['tier']=='SCREEN' and r['criteria_pass']]
    leader=max(gold or screen,key=lambda r:r['correct'],default=None)
    d.bind(a.output/'freeze_dev.json',dict(policies=frozen,leader=leader,scope='NEW_DEV_ONLY'))
    gate_people=set().union(*(set(x['T'].truth) for x in G.values()));del G;gc.collect()
    C=rank_phase(a,'CAL',ctx,fp,blocks,tracks)
    mets=[];pcs=[];stress=[];n=0
    for tr,obj in C.items():
        T=obj['T'];top=obj['top'];cf=obj['stress'];need(set(T.truth).isdisjoint(gate_people),'GATE/CAL person overlap')
        kn,na,ma=t.reasons(T)
        sampling.append(dict(phase='CAL',track=tr,groups=len(T),known=int(kn.sum()),natural_unknown=int(na.sum()),masked_unknown=int(ma.sum())))
        for cfg in CONFIGS:
            guard(a);name=tr+'__'+cfg;path=a.private/(name+'_cal.joblib')
            status(a,'V5D5_RUNNING',stage='CAL_AUDIT',active=name,cal_completed=n)
            rec=b.load_file(path,fp)
            if rec is None:
                r=b.load_file(a.private/(name+'_gate.joblib'),fp);need(r is not None,'frozen selector')
                if cfg in ('DIRECT','HGB_OPEN'):p=o.gate_predict(a,top,r['model'],cfg);sp=o.gate_predict(a,cf,r['model'],cfg)
                else:p=j.predict(a,top,r['model']);sp=j.predict(a,cf,r['model'])
                mm,pp=o.assess(T,top,p,'CAL',tr,cfg,r['policies'])
                ss=o.stress_rows(T,top,p,cf,sp,tr,cfg,r['policies'])
                rec=dict(metrics=mm,pcdt=pp,stress=ss);b.checkpoint_file(path,rec,fp);del r
            mets.extend(rec['metrics']);pcs.extend(rec['pcdt']);stress.extend(rec['stress']);n+=1
            v.save_tsv(a.output/'metricas.tsv',mets);v.save_tsv(a.output/'pcdt.tsv',pcs)
            v.save_tsv(a.output/'desconhecidos_stress.tsv',stress);v.save_tsv(a.output/'amostragem.tsv',sampling);log('CAL_DONE',name,n)
            del rec;gc.collect()
    v.save_tsv(a.output/'ranking.tsv',[r for r in mets if r['policy_selected']])
    v.save_tsv(a.output/'amostra_necessaria.tsv',o.plan_sizes())
    status(a,'V5D5_COMPLETE',stage='COMPLETE',experiments_done=len(frozen),cal_completed=n,leader_gate=leader,
       gold_dev=[r for r in mets if r['tier']=='GOLD' and r['criteria_pass']],
       screen_dev=[r for r in mets if r['tier']=='SCREEN' and r['criteria_pass']],
       warning='New SP development groups; never independent TEST or production. No pooling different methods as extra people.')
def pack(a):
    names=('status.json','amostragem.tsv','amostra_necessaria.tsv','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv',
           'ranking.tsv','fronteiras.tsv','desconhecidos_stress.tsv','candidatos_GATE.tsv','candidatos_CAL.tsv','freeze_dev.json','resources.json')
    files=[a.output/x for x in names if (a.output/x).is_file()];need(files,'no aggregate')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p in files:tar.add(p,arcname=p.name,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)
def selftest(a):
    j.selftest(a)
    T=pd.DataFrame(dict(eid=['a','b'],truth=['a','b'],known=[True,False],unknown_reason=['KNOWN','NATURAL'],scenario='GATE_LONG',pcdts=[(),()]))
    x={'T':T.iloc[:1],'top':{'score':np.array([.9])},'stress':{'score':np.array([.2])}}
    y={'T':T.iloc[1:],'top':{'score':np.array([.1])},'stress':{'score':np.array([.1])}}
    m=merge([{'X':x},{'X':y}],'X');need(len(m['T'])==2 and np.allclose(m['top']['score'],[.9,.1]),'merge grain')
    log('SELFTEST_OK V5D5 pooled unique persons and inherited veto')
def main():
    os.umask(0o077);p=argparse.ArgumentParser();p.add_argument('mode',choices=('export','legacy','shamam','pack','self-test'))
    p.add_argument('--output',type=Path,required=True);p.add_argument('--archive',type=Path)
    p.add_argument('--budget-min',type=int,default=480);p.add_argument('--memory',default='12GB');p.add_argument('--ml-threads',type=int,default=2)
    p.add_argument('--max-rss-gib',type=int,default=20);p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-cache-gib',type=int,default=100)
    p.add_argument('--shard',type=int,default=6000)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.uf='SP'
    a.output=b.safe_dir(a.output);a.cache=b.safe_dir(a.output/'cache')
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    need(sha(j.__file__)==PIN4 and sha(o.__file__)==j.PIN and sha(h.__file__)==o.PIN_H and sha(d.__file__)==h.PIN and sha(b.__file__)==d.PIN_B and sha(d5.__file__)==d.PIN_D,'pinned parents')
    if a.mode=='self-test':a.fixture=True;selftest(a);return
    host=os.uname().nodename.split('.')[0]
    need((host=='bureta' and a.mode in ('export','shamam')) or (host=='pipeta' and a.mode=='legacy'),'host/mode')
    need(2000<=a.shard<=8000 and (host!='pipeta' or a.ml_threads<=2),'resource caps')
    b.guard=h.guard
    with contextlib.ExitStack() as st:
        d5.lock(st,a.output,True)
        for path in ((SOURCE,) if a.mode=='export' else (SOURCE,SP_OLD,d.BUNDLE/'SP',d5.BUNDLE) if a.mode=='shamam' else (EXPORT,d5.BUNDLE,d5.WORK)):d5.lock(st,path,False)
        atomic(a.output/'resources.json',h.resources());status(a,'V5D5_RUNNING',stage='PREFLIGHT')
        try:
            if a.mode=='export':
                export_pairs(a,sources());status(a,'V5D5_EXPORT_COMPLETE',stage='COMPLETE')
            else:worker(a)
        except (b.Budget,KeyboardInterrupt) as e:status(a,'V5D5_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:status(a,'V5D5_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
