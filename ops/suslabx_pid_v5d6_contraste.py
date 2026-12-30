#!/usr/bin/env python3
"""V5D.6: contrastive open-set DEV on immutable V5D5 compact caches.
No candidate re-generation, TEST access, identity vote, or production write.
Candidates remain the fixed top of the primary track. Numeric peer context
is target-level confidence only, never evidence that two candidates are equal.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse, contextlib, gc, hashlib, json, re, tarfile, time
from pathlib import Path
import numpy as np
import pandas as pd
from scipy.special import expit, logit
from sklearn.ensemble import ExtraTreesClassifier, HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.decomposition import TruncatedSVD
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d5_ampliado as m
o=m.o; h=m.h; d=m.d; b=m.b; t=m.t; v=m.v; d5=m.d5
need=m.need; sha=m.sha; read=m.read; atomic=m.atomic; log=m.log
identity=m.identity
PIN='e97c7a1d6521f5c49ca7892f7528b9863cc26c808ee2e56e41413ad4618eb884'
TRACKS={'legacy':('LEGACY_HGB','LEGACY_ENS','LEGACY_LAT_HGB'),
        'shamam':('SHAMAM_HGB','SHAMAM_ENS')}
COUNTS={'GATE':87291,'CAL':96393}
CONF=('score','margin','gap','has','hard','clinical','dual','pool','agree3','base_agree','vote_score')
CONFIGS=('HGB_BASE','HGB_CONTEXT','HGB_CFS','HGB_CONTRAST','HGB_HARD24','HGB_PCDT',
         'ET_CONTRAST','LOGIT_PAIR','SVD_HGB','SVD_LOGIT_PAIR')
# Fixed lineage and deterministic sparse-pair context, no outcome-driven column list.
DENS=('gap_months','birth_gap','sex_match','cep_overlap_n','cep_present','base_present',
      'last_meds_j','last_cids_j','meds_j','cids_j','cep_target_n','v3_present')
SCOPE='V5D5_REEXPOSED_DEV_ONLY'
def guard(a):h.guard(a)
def status(a,state,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=state,mode=a.mode,uf='SP',scope=SCOPE,
      production_assignments=0,test_consumed=False,independent_test_required=True,
      elapsed_minutes=round((time.monotonic()-a.start)/60,2),**a.progress))
def validate_parent(a):
    p=a.parent; st=read(p/'status.json'); f=read(p/'manifest.json')
    typ='legacy' if a.mode in ('legacy','context') else 'shamam'
    need(st['status']=='V5D5_COMPLETE' and st['mode']==typ and st['uf']=='SP'
      and st['production_assignments']==0 and st['test_consumed'] is False and
      f['code']==PIN and f['mode']==typ and f['packages']==d5.versions()
      and set(f['tracks']).issubset(TRACKS[typ]) and
      st['cal_completed']==st['experiments_planned'],'V5D5 prerequisite / package drift')
    need(sha(m.__file__)==PIN,'V5D5 code drift')
    return f
def label_digest(T):
    # Only a whole-block ordering checksum (no person identifiers).
    dig=hashlib.sha256()
    for r,pc in zip(T.unknown_reason,T.pcdts):
        dig.update((str(r)+'|'+','.join(t.normalized_pc(pc))+'\n').encode())
    return dig.hexdigest()
def source_blocks(a,fp,role):
    priv=a.parent/'private'
    rx=re.compile(rf'{role}_(\d{{3}})_(\d{{6}})\.joblib$')
    files=[p for p in sorted(priv.glob(role+'_*.joblib')) if rx.fullmatch(p.name)]
    need(len(files)>0,'no completed rank cache')
    by={}; marks={}
    for p in files:
        guard(a)
        need(p.is_file() and not p.is_symlink() and p.stat().st_uid==os.getuid()
             and p.stat().st_mode&0o077==0,'private verified rank cache')
        rec=b.load_file(p,fp);need(rec is not None and set(rec['out'])==set(fp['tracks']),'rank checkpoint')
        key,off=map(int,rx.fullmatch(p.name).groups())
        parts=by.setdefault(key,[]);first=rec['out'][fp['tracks'][0]]['T']
        need(off==sum(len(z[fp['tracks'][0]]['T']) for z in parts),'rank shard offset')
        for tr,obj in rec['out'].items():
            need(obj['T'].equals(first) and len(obj['top']['X'])==len(first) and
                 len(obj['stress']['X'])==len(first) and not obj['stress']['good'].any(),'rank alignment')
        parts.append(rec['out']);marks[p.name]=sha(p.with_suffix('.json'))
    out={tr:[] for tr in fp['tracks']};blocks=[]
    manifest=read(m.EXPORT/'bundle.json')
    need(manifest['scope']=='SP_NEW_DEV_NUMERIC_REINDEXED_ONLY' and not manifest['test_consumed']
         and manifest['source']['code']==PIN,'numeric bundle scope')
    if fp['mode']=='legacy':need(fp['provenance']['bundle']==sha(m.EXPORT/'bundle.json'),'legacy export lineage')
    else:
        need(fp['provenance']['source']==manifest['source']['source'],'SHAMAM export lineage')
        need(set(fp['provenance']['blocks'])==set(manifest['source']['marks'].values()),'source markers')
    db=None
    try:
        if fp['mode']=='shamam':db=b.con(a,memory='4GB',threads=1)
        for block,parts in sorted(by.items()):
            objs={tr:m.merge(parts,tr) for tr in fp['tracks']}
            T=objs[fp['tracks'][0]]['T'];key=f'{role}_{block:03d}'
            spec=manifest['blocks'][key];need(len(T)==spec['people'],'block total')
            if db is None:
                need(T.eid.tolist()==[key+':'+str(g) for g in range(1,len(T)+1)],'legacy row order')
            else:
                # Verify private original ordering against the exact exported
                # row_number ORDER BY eid mapping; nothing leaves bureta.
                src=m.SOURCE/'private'/key
                need(sha(src/'complete.json')==manifest['source']['marks'][key],'source block drift')
                ids=db.execute(f"SELECT eid FROM {m.pq([src/'cep/targets.parquet'])} ORDER BY eid").fetchall()
                need(T.eid.tolist()==[z[0] for z in ids],'SHAMAM order mismatch')
            blocks.append(dict(key=key,n=len(T),order_digest=label_digest(T)))
            for tr in out:out[tr].append(objs[tr])
    finally:
        if db is not None:db.close()
    merged={tr:m.merge([{tr:x} for x in xs],tr) for tr,xs in out.items()}
    need(all(obj['T'].equals(merged[fp['tracks'][0]]['T']) for obj in merged.values()),'role alignment')
    need(sum(q['n'] for q in blocks)==COUNTS[role] and
         set(by)=={z['block'] for z in manifest['blocks'].values() if z['role']==role},'role completeness')
    return merged,blocks,marks
def clean(x):
    return np.nan_to_num(np.asarray(x,np.float32),nan=-1.,posinf=-1.,neginf=-1.)
def context(trackobjs,side):
    cols=[]; names=[]
    for tr,obj in sorted(trackobjs.items()):
        q=obj[side]
        for k in CONF:
            cols.append(clean(q[k]));names.append(tr+'__'+k)
    # Quality dispersion across tracks, explicitly not candidate ID agreement.
    for k in ('score','margin','vote_score'):
        x=np.column_stack([obj[side][k] for _,obj in sorted(trackobjs.items())])
        cols.extend([x.min(1),x.max(1),x.std(1)])
        names.extend([k+'_min',k+'_max',k+'_sd'])
    return clean(np.column_stack(cols)),names
def group_stats(ep,X,n):
    # All candidates, not just the winner. Count, mean, SD, and range.
    N=np.bincount(ep,minlength=n)
    cols=[np.log1p(N)]
    for x in X.T:
        valid=np.isfinite(x)
        e=ep[valid];z=x[valid].astype(np.float64)
        k=np.bincount(e,minlength=n);q=np.maximum(k,1)
        mean=np.bincount(e,weights=z,minlength=n)/q
        var=np.maximum(0,np.bincount(e,weights=z*z,minlength=n)/q-mean*mean)
        lo=np.full(n,np.inf);hi=np.full(n,-np.inf)
        np.minimum.at(lo,e,z);np.maximum.at(hi,e,z)
        lo[k==0]=0;hi[k==0]=0
        cols.extend([mean,np.sqrt(var),hi-lo,(N-k)/np.maximum(N,1)])
    return clean(np.column_stack(cols))
def density(a,role,blocks,fp):
    """Reuse V5D5 numeric pair table. No model replay or new candidates."""
    f=read(m.EXPORT/'bundle.json');db=b.con(a,memory='4GB',threads=1)
    rr=[];ss=[];names0=None
    try:
        for z in blocks:
            guard(a);key=z['key'];info=f['blocks'][key];path=m.EXPORT/key/'pairs.parquet'
            need(m.filecheck(path)==info['files']['pairs.parquet'],'pair integrity')
            names=[x for x in info['names'] if x in DENS or
                   (x.startswith('v3_') and re.search('gap|match|overlap|jacc|freq',x,re.I))]
            names=names[:24];need(len(names)>=5,'density fields')
            need(names0 is None or names0==names,'density schema');names0=names
            t.safe_features(names)
            P=db.execute('SELECT gid,y,'+','.join(d5.quote_col(x) for x in names)
                   +f' FROM {m.pq([path])} ORDER BY gid,ord').fetchdf()
            ep=P.gid.to_numpy(np.int64)-1;N=z['n'];need(len(P)==info['pairs'] and
                    ((ep>=0)&(ep<N)).all(),'density grain')
            x=P[names].to_numpy(np.float64);mask=~P.y.to_numpy(bool)
            rr.append(group_stats(ep,x,N));ss.append(group_stats(ep[mask],x[mask],N))
            log('DENSITY_DONE',role,key,N,len(P));del P,ep,x,mask;gc.collect()
    finally:db.close()
    ns=['density__log_n']+[f'density__{k}__{s}' for k in names0 for s in ('mean','sd','range','missing')]
    return np.concatenate(rr),np.concatenate(ss),ns
def pc_matrix(T):
    # Fixed clinical families from pre-existing definitions; observed PCDT
    # co-occurrence is not assumed to prove a clinical comorbidity.
    fam=sorted(t.FAM);codes=sorted(set().union(*(set(t.FAM[k]) for k in fam)))
    pc=[set(t.normalized_pc(p)) for p in T.pcdts]
    cols=[np.array([len(x) for x in pc],np.float32)]
    for k in fam:cols.append(np.array([bool(x&set(t.FAM[k])) for x in pc],np.float32))
    for k in codes:cols.append(np.array([k in x for x in pc],np.float32))
    return np.column_stack(cols)
def role_data(a,fp,role,export=False):
    objs,blocks,marks=source_blocks(a,fp,role)
    C,cn=context(objs,'top');S,sn=context(objs,'stress');need(cn==sn,'context schema')
    if fp['mode']=='legacy':
        dp=a.private/(role+'_density.joblib')
        f0=dict(parent=sha(a.parent/'manifest.json'),marks=marks,code=sha(__file__),scope=SCOPE)
        cached=b.load_file(dp,f0)
        if cached is None:
            cached=density(a,role,blocks,fp);b.checkpoint_file(dp,cached,f0)
        R,RS,rn=cached;C=np.column_stack((C,R));S=np.column_stack((S,RS));cn+=rn
    if a.mode=='fusion':
        peer=a.peer
        man=read(peer/'manifest.json')
        need(man['code']==sha(__file__) and man['scope']==SCOPE and
             man['bundle']==sha(m.EXPORT/'bundle.json'),'peer lineage')
        q=man['roles'][role];p=peer/(role+'.npz')
        need(p.is_file() and not p.is_symlink() and p.stat().st_uid==os.getuid() and p.stat().st_mode&0o077==0,'peer private path')
        need(q['blocks']==blocks and sha(p)==q['sha256'],'peer order / integrity')
        with np.load(p,allow_pickle=False) as z:
            need(set(z.files)=={'context','stress'},'peer array allowlist')
            R,RS=z['context'],z['stress']
        need(R.shape==RS.shape==(len(C),len(q['names'])) and np.isfinite(R).all() and np.isfinite(RS).all(),'peer array shape')
        C=np.column_stack((C,R));S=np.column_stack((S,RS));cn+=['PEER_'+x for x in q['names']]
    return objs,blocks,marks,clean(C),clean(S),cn
def export_context(a,fp):
    # Derived numeric context only, no labels, PCDT strings, person or
    # candidate IDs, raw feature rows or model binaries. Same source already
    # exists in bureta. CAL context generated without fitting/calibration.
    dest=b.safe_dir(a.context);roles={}
    for role in ('GATE','CAL'):
        status(a,'V5D6_RUNNING',stage='CONTEXT_'+role)
        obs,blocks,marks,C,S,cn=role_data(a,fp,role)
        p=dest/(role+'.npz');tmp=dest/(role+'.tmp')
        with tmp.open('wb') as f:np.savez_compressed(f,context=C,stress=S)
        os.replace(tmp,p)
        roles[role]=dict(blocks=blocks,sha256=sha(p),names=cn)
        del obs,C,S;gc.collect()
    atomic(dest/'manifest.json',dict(scope=SCOPE,code=sha(__file__),bundle=sha(m.EXPORT/'bundle.json'),roles=roles))
    status(a,'V5D6_CONTEXT_COMPLETE',stage='CONTEXT_COMPLETE')
def matrix(T,top,cfg,context,cn=None,raw_names=None):
    if cfg=='HGB_BASE':return clean(top['X'])
    cols=[top['X'],context]
    if cn is not None and raw_names is not None:
        # Relative comparison of the selected candidate against other
        # candidates in the very same shortlist. No target identity in X.
        pos={k:i for i,k in enumerate(cn)}
        for i,k in enumerate(raw_names):
            mean='density__'+k+'__mean';sd='density__'+k+'__sd'
            if mean in pos and sd in pos:
                v0=(top['X'][:,i]-context[:,pos[mean]])/np.maximum(context[:,pos[sd]],.05)
                cols.append(np.clip(v0,-20,20))
    if cfg=='HGB_PCDT':cols.append(pc_matrix(T))
    return clean(np.column_stack(cols))
def choose(X,y,seed):
    # Fit CFS only on training-fold rows; preserve the full representation
    # in the parallel non-CFS hypotheses.
    return d.cfs_greedy(X,y.astype(bool))
def representation(X,S,cfg,train,y):
    ix=np.arange(X.shape[1])
    if cfg=='HGB_CFS':
        ix=choose(X[train],y,0)
    scaler=svd=None
    linear='LOGIT' in cfg
    if linear or cfg.startswith('SVD'):
        scaler=StandardScaler().fit(X[np.ix_(train,ix)])
        if cfg.startswith('SVD'):
            Z=np.clip(scaler.transform(X[np.ix_(train,ix)]),-12,12)
            svd=TruncatedSVD(n_components=min(32,Z.shape[1]-1),n_iter=6,random_state=581).fit(Z)
    return ix,scaler,svd
def transform(X,rep):
    ix,scaler,svd=rep;Z=X[:,ix]
    if scaler is not None:Z=np.clip(scaler.transform(Z),-12,12)
    if svd is not None:Z=svd.transform(Z)
    return clean(Z)
def train(a,T,top,stress,X,S,idx,cfg):
    idx=np.asarray(idx);kk,nn,mm=t.reasons(T);good=top['good']
    tr=idx[top['hard'][idx]]
    y=good[tr].astype(np.int8)
    need(y.sum()>=40 and (y==0).sum()>=40,'insufficient training classes')
    with threadpool_limits(limits=a.ml_threads):
        rep=representation(X,S,cfg,tr,y);A=transform(X[tr],rep)
    # Real negative categories get explicit cost; hard counterfactuals are
    # added only from training people and NEVER to evaluation denominators.
    hard=cfg in ('HGB_CONTRAST','HGB_HARD24','ET_CONTRAST','LOGIT_PAIR','SVD_LOGIT_PAIR')
    weights=np.where(y,1.,np.where(nn[tr],32.,np.where(mm[tr],24.,8.)))
    paired=idx[kk[idx]&good[idx]&top['hard'][idx]&stress['hard'][idx]]
    if hard:
        z=idx[kk[idx]&stress['hard'][idx]]
        B=transform(S[z],rep)
        fac=1+ (24 if cfg=='HGB_HARD24' else 8)*np.clip(stress['score'][z],0,1)**4
        weights=np.r_[weights,12*fac]
        A=np.concatenate((A,B));y=np.r_[y,np.zeros(len(z),np.int8)]
        if cfg=='HGB_HARD24':
            weights[:len(tr)]*=np.where(good[tr],1.,1+8*np.clip(top['score'][tr],0,1)**4)
    weights=weights/weights.mean()
    guard(a)
    if 'LOGIT' in cfg:
        model=LogisticRegression(C=.3,max_iter=180,solver='lbfgs',random_state=581)
    elif cfg=='ET_CONTRAST':
        model=ExtraTreesClassifier(n_estimators=160,max_depth=18,min_samples_leaf=12,max_features=.65,
                                  n_jobs=a.ml_threads,random_state=581)
    else:
        model=HistGradientBoostingClassifier(max_iter=180,max_leaf_nodes=23,min_samples_leaf=40,
                 learning_rate=.05,l2_regularization=8,early_stopping=False,random_state=581)
    pair=None;center=0.;scale=1.
    with threadpool_limits(limits=a.ml_threads):
        model.fit(A,y,sample_weight=weights)
        if 'LOGIT_PAIR' in cfg and len(paired)>=40:
            # Genuine within-person contrast: difference between correctly
            # selected and the best impostor when truth is removed.
            delta=transform(X[paired],rep)-transform(S[paired],rep)
            pair=LogisticRegression(C=.1,max_iter=160,fit_intercept=False,solver='lbfgs',random_state=583)
            pair.fit(np.vstack((delta,-delta)),np.r_[np.ones(len(delta)),np.zeros(len(delta))])
            rs=pair.decision_function(transform(X[tr],rep));center=float(np.median(rs));scale=max(float(np.std(rs)),1e-3)
    guard(a)
    return dict(rep=rep,model=model,pair=pair,center=center,scale=scale)
def predict(a,X,top,obj):
    z=np.full(len(X),-1.);ii=np.flatnonzero(top['hard'])
    if not len(ii):return z
    with threadpool_limits(limits=a.ml_threads):
        for lo in range(0,len(ii),20000):
            guard(a);j=ii[lo:lo+20000];A=transform(X[j],obj['rep'])
            p=o.proba(obj['model'],A,1)
            if obj['pair'] is not None:
                rank=np.clip((obj['pair'].decision_function(A)-obj['center'])/obj['scale'],-8,8)
                p=expit(logit(np.clip(p,1e-9,1-1e-9))+.5*rank)
            z[j]=p
    return z
def best_bound(a,T,top,p):
    # Diagnostic lower-bound objective in addition to unchanged GOLD/SCREEN.
    kn,na,ma=t.reasons(T);nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    kinds=np.column_stack((kn&top['good'],kn&~top['good'],na,ma)).astype(np.int64)
    best=None;value=(-1.,0)
    for rule in ('ALL','clinical','dual','agree3','base_agree','pool'):
        guard(a)
        for margin in (0.,.05,.15):
            mask=top['hard']&(p>=0)&(top['margin']>=margin)
            if rule!='ALL':mask&=top[rule]
            ix=np.flatnonzero(mask);ix=ix[np.argsort(-p[ix],kind='stable')]
            if not len(ix):continue
            ends=np.r_[np.flatnonzero(p[ix][1:]!=p[ix][:-1]),len(ix)-1]
            counts=np.cumsum(kinds[ix],axis=0)[ends];n=counts.sum(1)
            keep=np.flatnonzero((n>=400)&(counts[:,0]/n>=.995))
            if not len(keep):continue
            mm0=t.metrics_counts(*counts[keep].T,nk,nn,nm)
            z=np.flatnonzero(mm0['ci95_lower']>=.99)
            if not len(z):continue
            j=int(z[np.argmax(mm0['projected_ppv_l95_05'][z])])
            key=(float(mm0['projected_ppv_l95_05'][j]),int(mm0['correct'][j]))
            if key>value:
                value=key;best=dict(rule=rule,score=0.,margin=margin,gate=float(p[ix[ends[keep[j]]]]))
    return best
def eval_rows(T,top,p,phase,tr,cfg,ps):
    # Existing tier logic + diagnostic; same person denominators.
    return o.assess(T,top,p,phase,tr,cfg,{'LONG':ps})
def plan(a,fp):
    # Fit all specified hypotheses on every track; no CAL ranking/selection.
    configs=CONFIGS
    if a.mode=='fusion':configs=('HGB_CONTEXT','HGB_CFS','HGB_CONTRAST','HGB_HARD24','HGB_PCDT','LOGIT_PAIR','SVD_HGB','SVD_LOGIT_PAIR')
    # Prioritize the D5 GATE leader; alternate representations so a
    # bounded run can compare multiple tracks before expensive ablations.
    lead=read(a.parent/'freeze_dev.json').get('leader') or {}
    tracks=sorted(fp['tracks'],key=lambda tr:(tr!=lead.get('track'),tr))
    return [(tr,cfg) for cfg in configs for tr in tracks]
def guard_fp(a,fp):
    f=dict(code=sha(__file__),mode=a.mode,scope=SCOPE,
       parent=sha(a.parent/'manifest.json'),parent_status=sha(a.parent/'status.json'),
       parent_freeze=sha(a.parent/'freeze_dev.json'),packages=d5.versions(),
       plan=plan(a,fp))
    if a.mode=='fusion':f['peer']=sha(a.peer/'manifest.json')
    # Rank checkpoint marker fingerprints (not data) tie resumes to all blocks.
    f['rank_markers']={p.name:sha(p) for p in sorted((a.parent/'private').glob('*.json'))
                      if re.fullmatch(r'(GATE|CAL)_\d{3}_\d{6}\.json',p.name)}
    return json.loads(json.dumps(f,sort_keys=True))
def worker(a,fp):
    F=guard_fp(a,fp);d.bind(a.output/'manifest.json',F)
    todo=plan(a,fp);G,blocks,marks,C,S,cn=role_data(a,fp,'GATE')
    raw_names=next(iter(read(m.EXPORT/'bundle.json')['blocks'].values()))['names'] if a.mode=='legacy' else None
    gate_schema=cn.copy()
    first=G[fp['tracks'][0]]['T'];gate_ids=set(first.truth)
    sampling=[];rows=[];front=[];sels=[];frozen={};foldrows=[]
    for tr,ob in G.items():
        kk,nn,mm=t.reasons(ob['T']);sampling.append(dict(phase='GATE',track=tr,groups=len(kk),known=int(kk.sum()),natural_unknown=int(nn.sum()),masked_unknown=int(mm.sum())))
    for tr,cfg in todo:
        guard(a);name=tr+'__'+cfg;path=a.private/(name+'_gate.joblib')
        status(a,'V5D6_RUNNING',stage='GATE_OOF',active=name,done=len(frozen),planned=len(todo))
        rec=b.load_file(path,F);ob=G[tr];T=ob['T'];top=ob['top'];stress=ob['stress']
        if rec is None:
            X=matrix(T,top,cfg,C,cn,raw_names);Z=matrix(T,stress,cfg,S,cn,raw_names);p=np.full(len(T),-1.);seen=np.zeros(len(T),np.int8);ff=[]
            for fold,(ii,jj) in enumerate(GroupKFold(5).split(X,groups=T.truth)):
                guard(a);need(set(T.truth.iloc[ii]).isdisjoint(T.truth.iloc[jj]),'fold overlap')
                fpath=a.private/(name+f'_fold{fold}.joblib');r=b.load_file(fpath,F)
                if r is None:
                    model=train(a,T,top,stress,X,Z,ii,cfg)
                    r=dict(ix=jj,p=predict(a,X[jj],o.subset(top,jj),model),
                       features=len(model['rep'][0]),latent=(0 if model['rep'][2] is None else model['rep'][2].n_components))
                    b.checkpoint_file(fpath,r,F);del model;gc.collect()
                need(np.array_equal(r['ix'],jj),'fold order')
                p[jj]=r['p'];seen[jj]+=1
                ff.append(dict(track=tr,variant=cfg,fold=fold,train=len(ii),validation=len(jj),
                               selected_features=r['features'],latent=r['latent']))
                log('FOLD_DONE',name,fold,len(jj))
            need((seen==1).all(),'OOF completeness')
            ps,fr=o.search(a,T,top,p);ps['DIAG_MAX_BOUND']=best_bound(a,T,top,p)
            met,_=eval_rows(T,top,p,'GATE',tr,cfg,ps)
            model=train(a,T,top,stress,X,Z,np.arange(len(T)),cfg)
            rec=dict(model=model,policies=ps,metrics=met,folds=ff,
                       frontiers=[dict(track=tr,variant=cfg,**x) for x in fr])
            b.checkpoint_file(path,rec,F);del model,X,Z,p;gc.collect()
        frozen[name]=rec['policies'];rows.extend(rec['metrics']);front.extend(rec['frontiers']);foldrows.extend(rec['folds'])
        sels.extend(dict(track=tr,variant=cfg,tier=k,policy=json.dumps(val,sort_keys=True)) for k,val in rec['policies'].items())
        for fn,data in [('metricas_gate.tsv',rows),('fronteiras.tsv',front),('seletores.tsv',sels),('folds.tsv',foldrows),('amostragem.tsv',sampling)]:
            v.save_tsv(a.output/fn,data)
        log('GATE_DONE',name,len(frozen),'/',len(todo));del rec;gc.collect()
    # Model and threshold selection fixed using GATE only (both splits have
    # previously been exposed to the team; all outputs are exploratory).
    gold=[r for r in rows if r['tier']=='GOLD' and r['criteria_pass']]
    screen=[r for r in rows if r['tier']=='SCREEN' and r['criteria_pass']]
    diag=[r for r in rows if r['tier']=='DIAG_MAX_BOUND' and r['policy_selected']]
    leader=max(gold or screen,key=lambda r:(r['correct'],r['projected_ppv_l95_05']),default=None)
    frontier=max(diag,key=lambda r:r['projected_ppv_l95_05'],default=None)
    d.bind(a.output/'freeze_dev.json',dict(scope=SCOPE,policies=frozen,leader_gate=leader,diagnostic_gate=frontier))
    del G,first,C,S;gc.collect()
    H,cb,cm,C,S,cn=role_data(a,fp,'CAL')
    need(cn==gate_schema,'GATE/CAL context schema')
    need(set(H[fp['tracks'][0]]['T'].truth).isdisjoint(gate_ids),'GATE CAL overlap')
    for tr,ob in H.items():
        kk,nn,mm=t.reasons(ob['T']);sampling.append(dict(phase='CAL',track=tr,groups=len(kk),known=int(kk.sum()),natural_unknown=int(nn.sum()),masked_unknown=int(mm.sum())))
    mets=[];pcs=[];stressrows=[];pairedrows=[];n=0
    # Same candidate within track: baseline D5 thresholds frozen on GATE.
    baselines={}
    for tr,ob in H.items():
        top=ob['top'];T=ob['T'];base=[]
        for cfg in m.CONFIGS:
            rr=b.load_file(a.parent/'private'/(tr+'__'+cfg+'_gate.joblib'),fp)
            need(rr is not None,'D5 baseline checkpoint')
            if cfg in ('DIRECT','HGB_OPEN'):p=o.gate_predict(a,top,rr['model'],cfg)
            else:p=m.j.predict(a,top,rr['model'])
            for tier in ('GOLD','SCREEN','PRATA99','PRATA98'):
                pol=rr['policies']['LONG'].get(tier)
                if pol is not None:
                    mr=next(x for x in rr['metrics'] if x['tier']==tier and x['view']=='LONG')
                    base.append((tier,cfg,mr['correct'],o.apply(top,p,pol)))
            del rr,p;gc.collect()
        baselines[tr]={tier:max((x for x in base if x[0]==tier),key=lambda x:x[2],default=None)
                       for tier in ('GOLD','SCREEN','PRATA99','PRATA98')}
    for tr,cfg in todo:
        guard(a);name=tr+'__'+cfg;path=a.private/(name+'_cal.joblib')
        status(a,'V5D6_RUNNING',stage='CAL_AUDIT',active=name,done=len(todo),cal_completed=n)
        rec=b.load_file(path,F);ob=H[tr];T=ob['T'];top=ob['top'];cf=ob['stress']
        if rec is None:
            r=b.load_file(a.private/(name+'_gate.joblib'),F);need(r is not None,'V6 frozen policy')
            X=matrix(T,top,cfg,C,cn,raw_names);Z=matrix(T,cf,cfg,S,cn,raw_names)
            p=predict(a,X,top,r['model']);sp=predict(a,Z,cf,r['model'])
            mm,pc=eval_rows(T,top,p,'CAL',tr,cfg,r['policies'])
            stress=o.stress_rows(T,top,p,cf,sp,tr,cfg,{'LONG':r['policies']})
            pp=[]
            for tier,old in baselines[tr].items():
                if old is None or r['policies'].get(tier) is None:continue
                new=o.apply(top,p,r['policies'][tier]);oldmask=old[3]
                pp.append(dict(track=tr,variant=cfg,tier=tier,baseline=old[1],
                    added=int((new&~oldmask).sum()),added_correct=int((new&~oldmask&top['good']).sum()),
                    removed=int((oldmask&~new).sum()),removed_correct=int((oldmask&~new&top['good']).sum())))
            rec=dict(metrics=mm,pcdt=pc,stress=stress,paired=pp)
            b.checkpoint_file(path,rec,F);del r,X,Z,p,sp;gc.collect()
        mets.extend(rec['metrics']);pcs.extend(rec['pcdt']);stressrows.extend(rec['stress']);pairedrows.extend(rec['paired']);n+=1
        for fn,data in [('metricas.tsv',mets),('pcdt.tsv',pcs),('desconhecidos_stress.tsv',stressrows),
                        ('comparacao_pareada.tsv',pairedrows),('amostragem.tsv',sampling)]:
            v.save_tsv(a.output/fn,data)
        log('CAL_DONE',name,n,'/',len(todo));del rec;gc.collect()
    ranking=[x for x in mets if x['policy_selected']]
    v.save_tsv(a.output/'ranking.tsv',ranking);v.save_tsv(a.output/'amostra_necessaria.tsv',o.plan_sizes())
    # Copy only aggregate D5 results to facilitate matched audit.
    for file in ('metricas_gate.tsv','metricas.tsv'):
        p=a.parent/file
        if p.is_file():(a.output/('v5d5_'+file)).write_bytes(p.read_bytes())
    leadcal=next((x for x in mets if leader and all(x[k]==leader[k] for k in ('track','variant','tier','view'))),None)
    status(a,'V5D6_COMPLETE',stage='COMPLETE',done=len(todo),cal_completed=n,leader_gate=leader,
       leader_cal=leadcal,diagnostic_gate=frontier,
       gold_dev=[x for x in ranking if x['tier']=='GOLD' and x['criteria_pass']],
       screen_dev=[x for x in ranking if x['tier']=='SCREEN' and x['criteria_pass']],
       warning='Previously exposed DEV; no independent validation, no pooling parallel tracks, no candidate identity consensus.')
def pack(a):
    names=('status.json','manifest.json','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv',
           'ranking.tsv','fronteiras.tsv','folds.tsv','amostragem.tsv','amostra_necessaria.tsv',
           'desconhecidos_stress.tsv','comparacao_pareada.tsv','freeze_dev.json',
           'v5d5_metricas_gate.tsv','v5d5_metricas.tsv','resources.json')
    # no raw profiles, identifiers, person-level scores, models, or NPZ.
    files=[a.output/n for n in names if (a.output/n).is_file()];need(files,'nothing to export')
    p=a.archive;tmp=p.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for f in files:
            # manifest has only hash, configs and package info.
            need(not f.is_symlink(),'aggregate path');tar.add(f,arcname=f.name,recursive=False)
    os.replace(tmp,p);log('PACK',p,p.stat().st_size)
def selftest(a):
    rng=np.random.default_rng(581);n=1500
    reason=np.repeat(['KNOWN','NATURAL','MASKED'],500);known=reason=='KNOWN';good=known.copy();good[:70]=False
    T=pd.DataFrame(dict(eid=[str(i) for i in range(n)],truth=[str(i) for i in range(n)],known=known,
       unknown_reason=reason,scenario='GATE_LONG',pcdts=[()]*n))
    X=rng.normal(size=(n,12)).astype(np.float32);X[:,0]+=3*good
    Y=rng.normal(size=X.shape).astype(np.float32);Y[:,0]-=3
    q=dict(good=good,hard=np.ones(n,bool),score=expit(X[:,0]),margin=np.full(n,.2),X=X,
       clinical=np.ones(n,bool),dual=np.ones(n,bool),pool=np.ones(n,bool),agree3=np.ones(n,bool),
       base_agree=np.ones(n,bool),has=np.ones(n,bool),gap=np.full(n,18),vote_score=expit(X[:,0]))
    cf={**q,'good':np.zeros(n,bool),'X':Y,'score':expit(Y[:,0])}
    C,cols=context({'A':dict(top=q,stress=cf)},'top');need(len(C)==n and len(cols)==C.shape[1],'context')
    z=group_stats(np.array([0,0,2]),np.array([[1.],[3.],[2.]]),3)
    need(np.isclose(z[0,1],2.) and np.isclose(z[0,2],1.) and z[1,0]==0,'density fixture')
    for cfg in CONFIGS:
        A=matrix(T,q,cfg,C);B=matrix(T,cf,cfg,C)
        tr,va=next(GroupKFold(5).split(A,groups=T.truth))
        model=train(a,T,q,cf,A,B,tr,cfg);p=predict(a,A[va],o.subset(q,va),model)
        need(np.isfinite(p).all() and np.median(p[good[va]])>np.median(p[~good[va]]),'contrast fixture '+cfg)
    need(len(label_digest(T))==64,'order digest')
    p=o.search(a,T,q,q['score'])[0];need(p['GOLD'] is None,'gold constraint')
    log('SELFTEST_OK V5D6 density, contrast, representation, grouped holdout, gold')
def main():
    os.umask(0o077);p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('legacy','shamam','fusion','context','pack','self-test'))
    p.add_argument('--output',required=True,type=Path);p.add_argument('--parent',type=Path);p.add_argument('--peer',type=Path)
    p.add_argument('--context',type=Path);p.add_argument('--archive',type=Path)
    p.add_argument('--budget-min',type=int,default=420);p.add_argument('--ml-threads',type=int,default=2)
    p.add_argument('--memory',default='8GB');p.add_argument('--max-rss-gib',type=int,default=18)
    p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-cache-gib',type=int,default=100)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.uf='SP'
    a.output=b.safe_dir(a.output);a.private=b.safe_dir(a.output/'private');a.cache=b.safe_dir(a.output/'cache')
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    if a.mode=='self-test':a.fixture=True;selftest(a);return
    host=os.uname().nodename.split('.')[0]
    need(host=='pipeta' and a.mode in ('context','legacy') and a.ml_threads<=2 or
         host=='bureta' and a.mode in ('shamam','fusion') and a.ml_threads<=8,'host caps')
    need(a.parent is not None and (a.mode!='fusion' or a.peer is not None) and
         (a.mode!='context' or a.context is not None),'input paths')
    with contextlib.ExitStack() as st:
        d5.lock(st,a.output,True);d5.lock(st,a.parent,False)
        if a.mode=='fusion':d5.lock(st,a.peer,False)
        fp=validate_parent(a);atomic(a.output/'resources.json',h.resources())
        status(a,'V5D6_RUNNING',stage='PREFLIGHT')
        try:
            if a.mode=='context':export_context(a,fp)
            else:worker(a,fp)
        except (b.Budget,KeyboardInterrupt) as e:
            status(a,'V5D6_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:
            status(a,'V5D6_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
