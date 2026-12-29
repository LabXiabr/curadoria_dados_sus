#!/usr/bin/env python3
"""V4U AM GO/SP: frozen replay, targeted open-set rejection, additional DEV,
reserve eligibility audit, and provisional longitudinal clusters. No PID writes.
A person inventory is necessary but not sufficient for independent validation.
No reserve >=90 is opened as a target or introduced into new DEV dictionaries.
Previously examined V4S is a diagnostic, never an independent test.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[_k]='1'
import argparse, contextlib, csv, gc, hashlib, io, json, math, shutil, tarfile, tempfile, time
from collections import Counter, defaultdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import joblib
import numpy as np
import pandas as pd
import suslabx_pid_v4t_especialistas as t

T_PIN='245579b5fcffe45f38d5dd5c5d125a092e5d0237a236adacea2927ee038da2e8'
S_PIN='9dee93be2d8ad4bea65de6fb9ab31aa577990d11eba1a5efe28a7c0132584027'
ROOT=t.ROOT
NAMES=('HGB_FULL','HGB_PC','ET_PC','RF_PC','HGB_NATURAL','HGB_OPEN','HGB_LAT32','ET_OPEN','PC_LOCAL','FAM_LOCAL')
SPEC={s[0]:s for s in t.SPECS}
# Stack two separate open-set components and a high-weight natural rejector.
# OOF base scores are cross-fitted but stacking is not a fully nested CV.
JOBS=[('U_STACK_DIRECT','FULL','HGB',128,'DIRECT','NONE'),
      ('U_STACK_OPEN','FULL','HGB',128,'OPEN','NONE'),
      ('U_STACK_NATURAL','FULL','HGB',256,'NATURAL','NONE')]
REQ=('status.json','metricas.tsv','seletores.tsv','pcdt.tsv','trajetorias.tsv')
EXTRA=('amostragem.tsv','reserva.tsv','veto.tsv','ranking.tsv','execucoes.tsv',
       'manifest_public.json','politicas.json','atribuicoes_status.tsv','resumo.json')
need=t.need; log=t.log; sha=t.sha

def legacy():
    global s,q,r,p,o,n,g,b,d,e,f,m,l,j,k
    need(sha(t.__file__)==T_PIN,'V4T pin')
    import suslabx_pid_v4s_temporal as s
    need(sha(s.__file__)==S_PIN,'V4S pin')
    t.legacy()
    q=s.q;r=s.r;p=s.p;o=s.o;n=s.n;g=s.g;b=s.b;d=s.d;e=s.e;f=s.f;m=s.m;l=s.l;j=l.j;k=l.k
    # Preserve V4Q/SP non-mutating rule-mask behavior.
    old=e.rule_mask
    e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()

def read_parent(a,path):
    return t.cache_read(SimpleNamespace(msha=a.tsha),path)

def stack_data(D,sc):
    # Candidate-level model probabilities, episode context, candidate agreement.
    # Scores, not labels or raw identifiers, are fed to the rejector.
    X=D['X']; ep=D['c'].ep.to_numpy(int); n=len(D['t'])
    mat=np.column_stack([sc[z] for z in NAMES]).astype(np.float32)
    need(mat.shape==(len(X),len(NAMES)) and np.isfinite(mat).all(),'stack score grain')
    extra=[mat]; names=['SCORE::'+z for z in NAMES]
    for i,z in enumerate(NAMES):
        ch=t.choose_episode(D['t'],mat[:,i],D['c'])
        best=ch['selected'][ep]==np.arange(len(ep))
        extra += [best[:,None],ch['margin'][ep,None],(ch['score'][ep]-mat[:,i])[:,None]]
        names += ['TOPFLAG::'+z,'EP_MARGIN::'+z,'DELTA_SCORE::'+z]
    extra += [mat.mean(1)[:,None],mat.min(1)[:,None],mat.std(1)[:,None],
              np.bincount(ep,minlength=n)[ep,None]]
    names+=['STACK_MEAN','STACK_MIN','STACK_SD','STACK_N']
    xx=np.column_stack([X,*extra]).astype(np.float32,copy=False)
    return t.make_data(D['t'],D['c'],xx,D['names']+names,D['baseline'])

def parent_scores(a,ds):
    out={z:{} for z in ('train','audit')}
    for name in NAMES:
        pth=a.tp/'models'/f'{name}_scores.joblib'; obj=read_parent(a,pth)
        need(obj is not None,'missing V4T score '+name)
        for D,z in zip(ds,('train','audit')):
            need(len(obj[z])==len(D['c']),'T score dimensions')
            out[z][name]=obj[z]
    return out

def predict_models(a,D,models):
    out={}
    for name in NAMES:
        t.budget(a)
        obj=read_parent(a,a.tp/'models'/f'{name}_model.joblib')
        need(obj is not None,'missing T model '+name)
        X,_=t.feature_matrix(D,SPEC[name][1])
        out[name]=t.predict(a,obj,D,X,np.arange(len(X)))
        del X,obj;gc.collect()
    DS=stack_data(D,out)
    for name,kind in models.items():
        obj=t.cache_read(a,a.p/'models'/f'{name}_model.joblib')
        need(obj is not None,'missing U model')
        out[name]=t.predict(a,obj,DS,DS['X'],np.arange(len(DS['X'])))
        del obj;gc.collect()
    return out

def augmented_scores(scores):
    scores=dict(scores)
    scores['ENS_RAW']=np.mean([scores[k] for k in ('HGB_PC','ET_PC','RF_PC')],axis=0)
    scores['ENS_SPECIAL']=np.mean([scores[k] for k in ('PC_LOCAL','FAM_LOCAL','HGB_OPEN')],axis=0)
    scores['U_STACK_MIN']=np.minimum.reduce([scores[z[0]] for z in JOBS])
    return scores

def policy_id(sid,pol):return sid+'__'+pol['mode']+'__'+pol['tier']

def freeze(a,ds,sc):
    """Only T OOF labels determine NEW thresholds. T audit, S and expanded labels
    never tune them. Known T winner policies are fixed from published T outputs."""
    fp=a.p/'policies.json'
    if fp.exists():
        z=t.readj(fp);need(z['manifest']==a.msha,'policy checkpoint')
        t.atomic(a.output/'politicas.json',dict(selection='T_FROZEN_AND_U_OOF_ONLY',policies=z['policies'],
            warning='Upstream scores cross-fitted, not fully nested. No independent claim.'))
        return z['policies']
    train,audit=ds;pols=[dict(id='BASELINE',experiment='BASELINE',policy=None,role='PRIMARY_SP' if a.uf=='SP' else 'REFERENCE')]
    prev=pd.read_csv(a.troot/'seletores.tsv',sep='\t')
    wanted=([('RF_PC','SOLO','SCREEN'),('HGB_LAT32','ADD','SCREEN'),('PC_LOCAL','ADD','PRATA99')]
            if a.uf=='GO' else [('ET_OPEN','ADD','SCREEN'),('ENS_RAW','ADD','PRATA99')])
    wanted.append(('HGB_FULL','VETO','SCREEN'))
    for sid,mode,tier in wanted:
        rr=prev.loc[prev.experiment.eq(sid)&prev['mode'].eq(mode)&prev.tier.eq(tier)]
        need(len(rr)==1,'published V4T selector absent '+sid)
        pol=json.loads(rr.iloc[0].policy);need(pol['mode']==mode and pol['tier']==tier,'T selector schema')
        pols.append(dict(id=policy_id(sid,pol),experiment=sid,policy=pol,role='PRIMARY_GO' if sid=='RF_PC' else 'T_FROZEN'))
    # VETO variants on original frozen matches, defined before looking at S.
    # Quantile cut from OOF baseline scores, agreement by reference mandatory.
    for sid in ('HGB_FULL','HGB_NATURAL','U_STACK_MIN'):
        ch=t.choose_episode(train['t'],sc[sid]['train'],train['c'])
        bm,br,bc,bv=train['baseline'];eligible=bm&t.same_ref(br,ch['ref'])&(ch['margin']>1e-10)&t.priority(train['t'])
        if not eligible.any():continue
        for retained in (.95,.80,.50):
            cut=float(np.quantile(ch['score'][eligible],1-retained))
            pol=dict(mode='VETO',tier='VETO_'+str(round(retained*100)),rule='ALL',cut=cut,margin=0.)
            pols.append(dict(id=policy_id(sid,pol),experiment=sid,policy=pol,role='VETO_DIAGNOSTIC'))
    # Candidate policies selected purely from OOF, with one best per role.
    candidates=[]
    for sid in [x[0] for x in JOBS]+['U_STACK_MIN']:
        ch=t.choose_episode(train['t'],sc[sid]['train'],train['c'])
        for pol in t.thresholds(train,ch):
            if pol['mode']=='VETO':continue
            mask,ok=t.policy_mask(train,ch,pol); rr=t.cohort_metrics(train,mask,ok,a.uf,sid,'OOF',pol)
            mm=rr[0]
            if pol['tier'] in ('STRICT','SCREEN') and not t.stability(rr,pol['tier']):continue
            candidates.append((pol['mode'],pol['tier'],(mm['correct'],mm['projected_ppv_l95_05'],mm['precision']),sid,pol))
    best={}
    for mode,tier,rank,sid,pol in candidates:
        kk=(mode,tier)
        if kk not in best or rank>best[kk][0]:best[kk]=(rank,sid,pol)
    for rank,sid,pol in best.values():
        pols.append(dict(id=policy_id(sid,pol),experiment=sid,policy=pol,role='U_SELECTED_OOF'))
    need(len(set(x['id'] for x in pols))==len(pols),'duplicate policy')
    t.atomic(fp,dict(manifest=a.msha,policies=pols))
    t.atomic(a.output/'politicas.json',dict(selection='T_FROZEN_AND_U_OOF_ONLY',policies=pols,
        warning='Upstream scores cross-fitted, not fully nested. No independent claim.'))
    return pols

def result_frame(D,scores,pols,partition='DEV'):
    t0=D['t'][['eid','truth','known','unknown_reason','scenario','pcdts']].copy()
    t0['partition']=partition
    ep=D['c'].ep.to_numpy(int);available=np.zeros(len(t0),bool);exists=np.zeros(len(t0),bool)
    exists[ep]=True;available[ep[D['c'].good.to_numpy(bool)]]=True
    t0['with_candidate']=exists;t0['correct_candidate']=available
    bm,br,bc,bv=D['baseline']
    chs={}
    for pp in pols:
        sid=pp['experiment'];pol=pp['policy'];id=pp['id']
        if pol is None:mask,ok=bm,bc
        else:
            if sid not in chs:chs[sid]=t.choose_episode(D['t'],scores[sid],D['c'])
            mask,ok=t.policy_mask(D,chs[sid],pol)
        t0[id+'_accept']=mask;t0[id+'_correct']=ok
    return t0

def evaluate(a,frame,pols,phase):
    t0=frame;rows=[];pc=[];veto=[];rank=[]
    views=[('ALL',t0.loc[t.priority(t0)])]+list(t0.groupby('scenario',sort=True))
    if phase in ('V4S_DIAGNOSTIC','EXPANDED_DEV'):
        views += [(str(z)+'/'+str(pt),v) for (z,pt),v in t0.groupby(['scenario','partition'])]
    for scope,v in views:
        base=v.BASELINE_accept.to_numpy(bool);bc=v.BASELINE_correct.to_numpy(bool)
        subgroups=[] if '/' in scope else [(code,sub) for code,sub in v.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts') if len(sub)>=100]
        for pp in pols:
            id=pp['id'];ma=v[id+'_accept'].to_numpy(bool);ok=v[id+'_correct'].to_numpy(bool)
            mm=t.met(v,ma,ok)
            row=dict(uf=a.uf,phase=phase,scenario=scope,experiment=pp['experiment'],policy_id=id,role=pp['role'],**mm)
            rows.append(row)
            if pp['policy'] and pp['policy']['mode']=='VETO':
                need(not np.any(ma&~base),'VETO added match')
                out=base&~ma;veto.append(dict(uf=a.uf,phase=phase,scenario=scope,policy_id=id,
                    rejected=int(out.sum()),rejected_correct=int((out&bc).sum()),
                    rejected_wrong=int((out&~bc).sum()),rejected_natural=int((out&v.unknown_reason.eq('NATURAL')).sum()),
                    rejected_masked=int((out&v.unknown_reason.eq('MASKED')).sum()),remaining_wrong=int((ma&~ok).sum())))
            if scope!='ALL' and '/' in scope:continue
            for code,sub in subgroups:
                pc.append(dict(uf=a.uf,phase=phase,scenario=scope,policy_id=id,pcdt=code,
                    **t.met(sub,sub[id+'_accept'],sub[id+'_correct'])))
    return rows,pc,veto

def source_inventory(a):
    # Enumerate previous scored target/candidate Parquets, not raw V2 population.
    old=r.exposure_files(a)
    paths={Path(z[0]) for z in old}
    for run in (a.v4qsp,a.v4r,*a.v4ss):
        need(run.is_dir(),'missing prior run '+str(run))
        paths.update((run/'private'/'samples').glob('*.parquet'))
        for pat in ('**/targets.parquet','**/pairs.parquet','**/features.parquet'):
            paths.update(run.glob(pat))
    # Include the actual sample, even if its processing stopped.
    for run in a.v4ss:
        inv=t.readj(run/'private'/'sample_inventory.json');b.verify(inv['artifacts'])
        paths.update(Path(x[0]) for x in inv['artifacts'])
    if a.uf=='SP':
        other=ROOT/'pid_v4u_go_20261226'/'private'/'sample_inventory.json'
        if other.is_file():
            ov=t.readj(other)
            prior=[x for x in ov['artifacts'] if Path(x[0]).parent.name=='samples']
            b.verify(prior);paths.update(Path(x[0]) for x in prior)
    return [b.stat(x) for x in sorted(paths)]

def sample(a,plans,src):
    """Inventory strict candidates without exposing any scores. New DEV uses
    only 0-89 and removes >all< 90-99 reserve refs from anchor dictionaries."""
    mark=a.p/'sample_inventory.json'
    if mark.exists():
        z=t.readj(mark);need(z['manifest']==a.msha,'sample checkpoint');b.verify(z['artifacts']);return z
    out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    db=g.connect(a,a.output/'spill')
    try:
        db.execute('CREATE TEMP TABLE prior_target(ref VARCHAR)').fetchall();db.execute('CREATE TEMP TABLE prior_reserve(ref VARCHAR)').fetchall()
        # Different exclusion sets: all previously labelled targets vs all
        # previously encountered reserved identities (including distractors).
        for i,x in enumerate(src):
            t.budget(a);path=Path(x[0]);rel=b.pq([path]);cols={z[0] for z in db.execute('DESCRIBE SELECT * FROM '+rel).fetchall()}
            if 'truth' in cols:cc='truth'
            elif 'ref' in cols and path.name not in ('pairs.parquet','features.parquet'):cc='ref'
            else:cc=None
            if cc:
                db.execute(f'INSERT INTO prior_target SELECT DISTINCT CAST({cc} AS VARCHAR) FROM {rel} WHERE {cc} IS NOT NULL').fetchall()
            for cc in ('truth','ref'):
                if cc in cols:
                    x0=f'CAST({cc} AS VARCHAR)'
                    db.execute(f'INSERT INTO prior_reserve SELECT DISTINCT {x0} FROM {rel} WHERE {cc} IS NOT NULL AND {g.bucket(x0)}>=90').fetchall()
            if (i+1)%50==0:log('U_EXPOSURE',a.uf,i+1,'/',len(src))
        for sql in ('CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM prior_target','DROP TABLE prior_target',
                    'CREATE TEMP TABLE exposed90 AS SELECT DISTINCT ref FROM prior_reserve','DROP TABLE prior_reserve'):
            db.execute(sql).fetchall()
        prev=r.scalar(db,'SELECT count(*) FROM excluded');exp90=r.scalar(db,'SELECT count(*) FROM exposed90')
        # Materialize hold-out refs for all anchor periods, including GO.
        aps=sorted(set(x for pl in plans.values() for x in d.paths(a,pl)[0]))
        held=a.p/'held90.parquet'
        b.copy(db,held,f'SELECT DISTINCT ref FROM {b.pq(aps)} WHERE ref IS NOT NULL AND {g.bucket("ref")}>=90')
        need(r.scalar(db,f'SELECT count(*) FROM {b.pq([held])} WHERE {g.bucket("ref")}<90')==0,'hold grain')
        rows=[];reserve=[];specs=[];arts=[b.stat(held)]
        caps={'KNOWN':a.known_cap,'NATURAL':a.unknown_cap,'MASKED':a.unknown_cap}
        for z,pl in plans.items():
            t.budget(a);ap,tp,aa,ta=d.paths(a,pl)
            db.execute(f'CREATE OR REPLACE TEMP TABLE hist AS SELECT DISTINCT e.ref FROM {b.pq(ap)} e JOIN {b.pq(aa)} a USING(ref) WHERE a.ok').fetchall()
            db.execute(f"""CREATE OR REPLACE TEMP TABLE pop AS SELECT e.eid,e.ref FROM {b.pq(tp)} e JOIN {b.pq(ta)} a USING(ref) WHERE a.ok
                QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v4u_ep:'||e.eid),e.eid)=1""").fetchall()
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS SELECT v.eid,v.ref,
              CASE WHEN h.ref IS NULL THEN 'NATURAL' WHEN hash('v3_open:'||v.ref)%5=0 THEN 'MASKED' ELSE 'KNOWN' END reason,
              {g.bucket('v.ref')} bucket
              FROM pop v LEFT JOIN hist h USING(ref)
              WHERE NOT EXISTS(SELECT 1 FROM excluded x WHERE x.ref=v.ref)""").fetchall()
            # Do not sum these counts across temporal windows (same person may recur).
            for reason in r.REASONS:
                cond='reason='+b.q(reason)
                av=r.scalar(db,'SELECT count(*) FROM elig WHERE bucket>=90 AND '+cond+' AND NOT EXISTS(SELECT 1 FROM exposed90 x WHERE x.ref=elig.ref)')
                reserve.append(dict(uf=a.uf,scenario=z,reason=reason,eligible_after_inventory=av,
                                    opened=0,scope='INVENTORY_ONLY_NOT_PROVEN_INDEPENDENT'))
            # One joint block per mixed strata reduces repeated dictionary scans.
            picks=[]
            for reason in r.REASONS:
                cond='bucket<90 AND reason='+b.q(reason)
                av=r.scalar(db,'SELECT count(*) FROM elig WHERE '+cond)
                take=min(av,caps[reason]);caps[reason]-=take
                rows.append(dict(uf=a.uf,scenario=z,reason=reason,eligible=av,selected=take,partition='OTHER89'))
                if take:picks.append(f"(SELECT eid,ref,reason FROM elig WHERE {cond} ORDER BY hash('v4u_draw:'||ref),ref LIMIT {take})")
            if not picks:continue
            db.execute('CREATE OR REPLACE TEMP TABLE chosen AS '+' UNION ALL '.join(picks)).fetchall()
            count=r.scalar(db,'SELECT count(*) FROM chosen')
            # Interleave strata in blocks, but keep deterministic ordering.
            for i in range(0,count,a.chunk):
                name=f'{z}_U_M{i//a.chunk:03d}';path=out/(name+'.parquet');size=min(a.chunk,count-i)
                b.copy(db,path,f"SELECT eid,ref FROM chosen ORDER BY hash('v4u_mix:'||ref),ref LIMIT {size} OFFSET {i}")
                need(r.scalar(db,f'SELECT count(*) FROM {b.pq([path])} JOIN excluded USING(ref)')==0,'new target overlap')
                need(r.scalar(db,f'SELECT count(*) FROM {b.pq([path])} WHERE {g.bucket("ref")}>=90')==0,'reserve target contamination')
                counts=dict(db.execute(f"SELECT c.reason,count(*) FROM chosen c JOIN {b.pq([path])} x USING(ref) GROUP BY 1").fetchall())
                arts.append(b.stat(path));specs.append(dict(name=name,scenario=z,partition='OTHER89',groups=size,path=str(path),reasons=counts))
            db.execute('INSERT INTO excluded SELECT ref FROM chosen').fetchall()
        b.verify(src);iv=dict(manifest=a.msha,samples=specs,artifacts=arts,prior_targets=prev,exposed90=exp90,rows=rows,reserve=reserve)
        t.atomic(mark,iv);t.save_tsv(a.output/'amostragem.tsv',rows);t.save_tsv(a.output/'reserva.tsv',reserve)
        return iv
    finally:db.close()

def go_data(a,root,sp,fr,plan,held,side,previous):
    if previous:
        vm=p.check_block(root/'v4');p.check_block(root/'v3');p.check_block(root/'pcdt',a.ssha)
        base=root/'v4/features.parquet';tar=root/'v4/targets.parquet';feat=vm['features'];v3=root/'v3/pairs.parquet'
        pc=root/'pcdt/pairs.parquet';pt=root/'pcdt/targets.parquet'
    else:
        base,tar,feat,v3=g.pair_block(a,plan,Path(sp['path']),held,root/'v3',root/'v4',side,sp['groups'],True)
        with patch.object(o,'map_table',side_effect=r.map_table):
            pc,pt,_=o.make_block(a,plan,Path(sp['path']),held,base,tar,root/'pcdt')
    xx,yy,rich=r.load(a,sp['name'],pc,pt,base,v3,feat);parts=[]
    ctx=SimpleNamespace(msha=fr['manifest'])
    a.gold=fr['winner']['policy']
    for z in range(5):
        y=yy[yy.fold.eq(z)]
        if y.empty:continue
        x=xx[xx.fold.eq(z)]
        models=g.cached(ctx,Path(fr['models'][z]['file']));need(models is not None,'GO model missing')
        sc=p.rank_predict(a,x,models);bt=q.qtop(x,y,sc,rich,tuple(fr['winner']['members']))
        parts.append(t.go_top_data(a,x,y,models,rich,bt));del models,sc,bt;gc.collect()
    return t.combine_data(parts)

def sp_data(a,root,sp,pol,idx,svd,plan,held,side,previous):
    if previous:
        vm=p.check_block(root/'v4');p.check_block(root/'v3')
        block=(root/'v4/features.parquet',root/'v4/targets.parquet',vm['features'],root/'v3/pairs.parquet')
        # Load the already-scored pair embeddings from S under its manifest.
        ctx=SimpleNamespace(**vars(a));ctx.output=a.sroot;ctx.msha=a.ssha
        need((ctx.output/'private'/f"svd_{sp['name']}.json").is_file(),'S SVD cache missing')
    else:
        block=g.pair_block(a,plan,Path(sp['path']),held,root/'v3',root/'v4',side,sp['groups'],True);ctx=a
    db=g.connect(a,a.output/'spill')
    try:pp,tt,fs=f.load_block(ctx,db,sp['name'],block,plan,svd)
    finally:db.close()
    pc=tt[['eid','cids']].copy();pc['pcdts']=pc.cids.map(s.pcdt_membership);pc=pc[['eid','pcdts']]
    full,meta=m.rank_frames(a,pp,tt,fs,idx);del pp,tt;gc.collect()
    captured={};orig_extend=k.extend;orig_combine=j.combine;orig_candidate=l.candidate_frame
    def extend(*ar,**kw):
        z=orig_extend(*ar,**kw);captured['base']=z;return z
    def combine(*ar,**kw):
        z=orig_combine(*ar,**kw);captured['base']=z;return z
    def candidate(*ar,**kw):
        # S already cached this exact candidate matrix; verify checksum and
        # canonical row order before reuse. Otherwise reconstruct only matrix
        # from the rescored existing pairs, in U's own directory.
        z=None
        if previous:
            can=ar[2][ar[1]]
            old=g.cached(SimpleNamespace(msha=a.ssha),a.sroot/'private'/'blocks'/sp['name']/'infer'/'candidates_CAL.joblib')
            prev=g.cached(SimpleNamespace(msha=a.ssha),a.sroot/'private'/'blocks'/sp['name']/'s_consolidated.joblib')
            if old is not None and prev is not None and np.array_equal(can.eid,prev.eid) and np.array_equal(can.truth,prev.truth):
                z=old
        if z is None:z=orig_candidate(*ar,**kw)
        captured['cd']=z;return z
    # Replaying the frozen V4L chain recovers reference alignment for actual
    # VETO; s_consolidated stored correctness but not the selected ref.
    folder=a.p/'replay'/sp['name'];folder.mkdir(exist_ok=True,parents=True,mode=0o700)
    with patch.object(k,'extend',side_effect=extend),patch.object(j,'combine',side_effect=combine),patch.object(l,'candidate_frame',side_effect=candidate):
        rr=m.infer(a,'CAL',full,meta,pol,folder)
    base=captured['base'];cd=captured['cd']
    need(np.array_equal(rr.V4L_accepted.to_numpy(bool),base[0]) and np.array_equal(rr.V4L_correct.to_numpy(bool),base[2]),'V4L recovered reference replay')
    can=rr[['eid','truth','known','unknown_reason']].merge(pc,on='eid',how='left',validate='one_to_one').assign(scenario=sp['scenario'])
    need(np.array_equal(can.eid,rr.eid),'SP PCDT order')
    c=cd['c'].rename(columns={'CLINICAL':'clinical','UNIQUE':'unique'})
    return t.make_data(can,c,cd['X'],a.feature_names,base)

def replay_check(a,D,sp,fr,previous):
    need(len(D['t'])==sp['groups'] and D['t'].truth.is_unique,'block target grain')
    if not previous:
        need(dict(D['t'].unknown_reason.value_counts())==sp['reasons'],'expanded sampling stratum changed')
        return
    old=g.cached(SimpleNamespace(msha=a.ssha),a.sroot/'private'/'blocks'/sp['name']/'s_consolidated.joblib')
    need(old is not None,'S consolidated missing')
    v=old.set_index('truth').reindex(D['t'].truth)
    need(v.known.notna().all() and np.array_equal(v.known.to_numpy(bool),D['t'].known.to_numpy(bool)) and np.array_equal(v.unknown_reason,D['t'].unknown_reason),'S replay target mismatch')
    if a.uf=='GO':
        with patch.object(p,'rule',side_effect=q.qrule):a0=p.accept(v,fr['winner']['policy'])
        ok=v.correct.to_numpy(bool)
    else:a0=v.V4L_accepted.to_numpy(bool);ok=v.V4L_correct.to_numpy(bool)
    bm,br,bc,bv=D['baseline']
    need(np.array_equal(a0,bm) and np.array_equal(ok[bm],bc[bm]),'S frozen baseline mismatch')

def cluster_stats(clusters,truth):
    z=t.cluster_metrics(clusters,truth);truth_n=Counter(truth);groups=Counter();bc_p=bc_r=0.
    for cl in clusters:
        cnt=Counter(truth[i] for i in cl)
        groups.update(cnt.keys())
        for ref,n0 in cnt.items():
            bc_p+=n0*n0/len(cl);bc_r+=n0*n0/truth_n[ref]
    z.update(mixed_clusters=z['multi_clusters']-z['pure_clusters'],people_split=sum(x>1 for x in groups.values()),
        bcubed_precision=bc_p/max(1,len(truth)),bcubed_recall=bc_r/max(1,len(truth)))
    return z

def trajectory(a,plans):
    path=a.output/'trajetorias.tsv'
    out=[]
    if path.exists():
        data=pd.read_csv(path,sep='\t')
        if 'scope' in data:out=data.to_dict('records')
    completed={x['scenario'] for x in out if x['scope']=='ALL'}
    # Complete non-reserve geographic cells, not a thin sample of persons.
    # Audited CNS population only; reserved groups and unresolved rows excluded.
    for z in ('LATE','TEST','CAL'):
        if z in completed:continue
        t.budget(a);_,tp,_,ta=d.paths(a,plans[z]);db=g.connect(a,a.output/'spill')
        try:
            db.execute(f"""CREATE TEMP TABLE pop AS SELECT e.eid,e.ref AS truth,e.sx,e.blo,e.bhi,e.m0,e.m1,
              e.muns,e.cneses,e.meds,e.cids,e.regimens,list_extract(e.muns,1) mun,list_extract(e.cneses,1) cnes
              FROM {b.pq(tp)} e JOIN {b.pq(ta)} a USING(ref)
              WHERE a.ok AND {g.bucket('e.ref')}<90 AND e.sx IN (1,2) AND e.blo<=e.bhi
              AND list_count(e.muns)=1 AND list_count(e.cneses)=1""").fetchall()
            # Rank cells deterministically, include full cells up to a row cap.
            # Huge single cells cannot monopolize all capacity; disclose exclusions.
            db.execute(f"""CREATE TEMP TABLE cells AS SELECT sx,mun,cnes,count(*) n FROM pop GROUP BY 1,2,3""").fetchall()
            eligible=r.scalar(db,'SELECT count(*) FROM pop')
            maxcell=max(1000,a.cluster_rows//5)
            db.execute(f"""CREATE TEMP TABLE take AS SELECT sx,mun,cnes,n FROM
              (SELECT *,sum(n) OVER(ORDER BY hash('v4u_cell:'||sx||':'||mun||':'||cnes),sx,mun,cnes) cum
                FROM cells WHERE n<={maxcell}) WHERE cum<={a.cluster_rows}""").fetchall()
            df=db.execute('SELECT p.* EXCLUDE(mun,cnes) FROM pop p JOIN take USING(sx,mun,cnes) ORDER BY eid').fetchdf()
            cells=r.scalar(db,'SELECT count(*) FROM take');excluded_dense=r.scalar(db,f'SELECT coalesce(sum(n),0) FROM cells WHERE n>{maxcell}')
        finally:db.close()
        need(df.eid.is_unique,'trajectory episode grain')
        truth=df.pop('truth').tolist();data=df.to_dict('records')
        for x in data:
            for col in ('muns','cneses','meds','cids','regimens'):x[col]=list(x[col]) if x[col] is not None else []
        pmap=defaultdict(set)
        for i,x in enumerate(data):
            for code in s.pcdt_membership(x['cids']):pmap[code].add(i)
        for strict in (False,True):
            t.budget(a);cl=t.cluster_diagnostic(data,strict)
            pre=dict(uf=a.uf,scenario=z,strategy='EXACT_REGIMEN_1M' if strict else 'MED_CID_2M',
                     eligible_episodes=eligible,selected_cells=cells,excluded_big_cell_episodes=int(excluded_dense),
                     warning='COMPLETE_NONRESERVE_CELLS_AUDITED_CNS_ONLY; pair CI descriptive; PCDT restricted inside selected cells')
            out.append(dict(**pre,scope='ALL',pcdt='',**cluster_stats(cl,truth)))
            for code,ix in sorted(pmap.items()):
                if len(ix)<100:continue
                ids=sorted(ix);ii={v:i for i,v in enumerate(ids)}
                sub=[[ii[v] for v in c if v in ii] for c in cl];sub=[c for c in sub if c]
                out.append(dict(**pre,scope='PCDT',pcdt=code,**cluster_stats(sub,[truth[v] for v in ids])))
        t.save_tsv(path,out);log('U_TRAJECTORY',a.uf,z,len(data),cells)
    return out

def reports(a,pols,dev,temporal,expanded,stage,reason=None):
    if not hasattr(a,'dev_reports'):
        a.dev_reports=[evaluate(a,fr,pols,phase) for phase,fr in [('OOF',dev[0]),('AUDIT_DEV',dev[1])]]
    out=[r for group in a.dev_reports for r in group[0]];pc=[r for group in a.dev_reports for r in group[1]];vt=[r for group in a.dev_reports for r in group[2]]
    for phase,fr in [('V4S_DIAGNOSTIC',temporal),('EXPANDED_DEV',expanded)]:
        if fr is None or fr.empty:continue
        aa,bb,cc=evaluate(a,fr,pols,phase);out+=aa;pc+=bb;vt+=cc
    t.save_tsv(a.output/'metricas.tsv',out);t.save_tsv(a.output/'pcdt.tsv',pc);t.save_tsv(a.output/'veto.tsv',vt)
    pooled=[x for x in out if x['scenario']=='ALL']
    t.save_tsv(a.output/'seletores.tsv',pooled)
    ranks=[]
    for phase,fr in [('OOF',dev[0]),('AUDIT_DEV',dev[1]),('V4S_DIAGNOSTIC',temporal),('EXPANDED_DEV',expanded)]:
        if fr is None or fr.empty:continue
        for scenario,v in [('ALL',fr.loc[t.priority(fr)])]+list(fr.groupby('scenario')):
            ranks.append(dict(uf=a.uf,phase=phase,scenario=scenario,groups=len(v),known=int(v.known.sum()),
                with_candidate=int(v.with_candidate.sum()),known_with_correct_candidate=int(v.correct_candidate.sum())))
    t.save_tsv(a.output/'ranking.tsv',ranks)
    t.save_tsv(a.output/'atribuicoes_status.tsv',[dict(uf=a.uf,status='M_NOT_HOMOLOGATED',production_assignments=0),
        dict(uf=a.uf,status='G_DIAGNOSTIC_ONLY',production_assignments=0)])
    summary=dict(uf=a.uf,status=stage,reason=reason,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
         independent_test_required=True,test_consumed=False,production_assignments=0,
         temporal_groups=0 if temporal is None else len(temporal),expanded_groups=0 if expanded is None else len(expanded),
         planned_temporal_groups=getattr(a,'planned_temporal',0),planned_expanded_groups=getattr(a,'planned_expanded',0),
         reserve_status=getattr(a,'reserve_status','INVENTORY_PENDING'),
         reserve_eligible_by_scenario=getattr(a,'reserve_counts',{}),
         evaluation='DEV_AND_EXPOSED_TEMPORAL_ONLY',
         pooled=pooled,warning='No new independent holdout opened; no PID materialization; U stacked OOF not fully nested.')
    t.atomic(a.output/'status.json',summary);t.atomic(a.output/'resumo.json',summary)
    log('U_STATUS',a.uf,stage,summary['temporal_groups'],summary['expanded_groups'],summary['elapsed_minutes'])

def run(a):
    legacy();a.mode=a.uf
    a.sp_pilot=ROOT/'pid_v4m_piloto_20261224';a.v4q=ROOT/'pid_v4q_go_20261224'
    a.v4qsp=ROOT/'pid_v4q_sp_20261224';a.v4r=ROOT/'pid_v4r_go_20261224'
    a.v4ss=[ROOT/f'pid_v4s_{uf}_20261225' for uf in ('go','sp')]
    a.sroot=ROOT/f'pid_v4s_{a.uf.lower()}_20261225';a.troot=ROOT/f'pid_v4t_{a.uf.lower()}_20261225';a.tp=a.troot/'private'
    q.init(a)
    with contextlib.ExitStack() as locks:
        roots=(a.v4n,a.v4o,a.v4p,a.v4q,a.v4qsp,a.v4r,a.v4g,a.v4h,a.v4j,a.v4k,a.v4l,a.troot,*a.v4ss)
        for root in dict.fromkeys(roots):q.lock(locks,root)
        q.lock(locks,a.output,True)
        a.tsha=sha(a.troot/'manifest.json');a.ssha=sha(a.sroot/'manifest.json')
        tm=t.readj(a.troot/'manifest.json');ts=t.readj(a.troot/'status.json')
        need(tm['code']==T_PIN and ts['status']=='V4T_COMPLETE' and ts['evaluation']=='EXPOSED_DEV_ONLY','T provenance')
        sm=t.readj(a.sroot/'manifest.json')
        need(sm['code']==S_PIN and sm['evaluation']=='TARGET_ONLY_TEMPORAL_NOT_STRICT','S provenance')
        siv=t.readj(a.sroot/'private'/'sample_inventory.json');need(siv['manifest']==a.ssha,'S inventory');b.verify(siv['artifacts'])
        cfg=t.readj(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
        plans={z:dict(cfg['plans'][z+'_'+a.uf],split='CAL') for z in s.Z}
        sources=[b.checked(a.v2,x) for pl in plans.values() for ps in d.paths(a,pl) for x in ps]
        src=source_inventory(a)
        # Pin all required DEV scores/models, datasets and selected published rules.
        marker=[a.troot/'manifest.json',a.troot/'status.json',a.troot/'seletores.tsv',a.sroot/'manifest.json',a.sroot/'status.json']
        marker += [a.tp/(v+'.json') for v in ('train_full','audit_full')]
        marker += [a.tp/'models'/f'{sid}_{kind}.json' for sid in NAMES for kind in ('scores','model')]
        hashes={str(x):sha(x) for x in marker}
        if a.uf=='GO':
            qm,qs,fr,fs=r.verify_frozen(a);a.frequency=qm['frequency'];a.cap=qm['cap'];a.recent=qm['recent'];pol=idx=svd=None
            frozen=dict(go_policy_hash=fs)
        else:
            pol,idx,frozen=s.verify_sp(a);fr=None;svd=m.load(a,'g','svd.joblib')
        fp=dict(code=sha(__file__),uf=a.uf,parent_hashes=hashes,plans=plans,prior=src,sources=sources,
            frozen=frozen,jobs=JOBS,models=NAMES,known_cap=a.known_cap,unknown_cap=a.unknown_cap,chunk=a.chunk,
            cluster_rows=a.cluster_rows,ml_threads=a.ml_threads,trees=a.trees,memory=a.memory,
            sklearn=__import__('sklearn').__version__,numpy=np.__version__,pandas=pd.__version__)
        q.set_manifest(a,fp);a.status_owned=True
        t.atomic(a.output/'manifest_public.json',dict(uf=a.uf,manifest_sha256=a.msha,code_sha256=fp['code'],
            v4t_manifest=a.tsha,v4s_manifest=a.ssha,source_artifacts=len(sources),exposure_artifacts=len(src),
            mapping_sha256=o.MAPPING_SOURCE_SHA256,plans=plans,features='V4T full + frozen OOF model scores, margins, disagreement',
            known_cap=a.known_cap,unknown_cap_each=a.unknown_cap,chunk=a.chunk,cluster_rows=a.cluster_rows,
            versions={z:fp[z] for z in ('sklearn','numpy','pandas')},
            validation='DEV only; protected 90-99 never scored as new targets; prior V4S replay separate'))
        t.atomic(a.output/'status.json',dict(status='V4U_PREPARE',uf=a.uf,production_assignments=0,test_consumed=False,independent_test_required=True))
        for name in REQ[1:]:
            if not (a.output/name).exists():t.save_tsv(a.output/name,[])
        ds=tuple(read_parent(a,a.tp/(v+'.joblib')) for v in ('train_full','audit_full'))
        need(all(x is not None for x in ds),'T datasets');need(not set(ds[0]['t'].truth)&set(ds[1]['t'].truth),'T overlap')
        raw=parent_scores(a,ds);D2=tuple(stack_data(D,raw[tag]) for D,tag in zip(ds,('train','audit')))
        sc={sid:{tag:raw[tag][sid] for tag in ('train','audit')} for sid in NAMES}
        for spec in JOBS:
            t.budget(a);log('U_STACK',a.uf,spec[0]);sc[spec[0]]=t.experiment(a,*D2,spec)
        aug={tag:augmented_scores({sid:x[tag] for sid,x in sc.items()}) for tag in ('train','audit')}
        sc={sid:{tag:aug[tag][sid] for tag in ('train','audit')} for sid in aug['train']}
        pols=freeze(a,ds,sc)
        # Exact replay of published T policies before scoring any new targets.
        oldsel=pd.read_csv(a.troot/'seletores.tsv',sep='\t');replays=[]
        for row in pols:
            if row['role'] not in ('PRIMARY_GO','T_FROZEN'):continue
            pol=row['policy'];sid=row['experiment']
            ref=oldsel[(oldsel.experiment==sid)&(oldsel['mode']==pol['mode'])&(oldsel.tier==pol['tier'])]
            need(len(ref)==1,'T selector replay')
            for D,tag,phase in zip(ds,('train','audit'),('oof','audit')):
                ch=t.choose_episode(D['t'],aug[tag][sid],D['c']);mask,ok=t.policy_mask(D,ch,pol);ix=t.priority(D['t'])
                met=t.met(D['t'].loc[ix],mask[ix],ok[ix])
                need(met['accepted']==int(ref.iloc[0][phase+'_accepted']) and met['correct']==int(ref.iloc[0][phase+'_correct']),'T policy count changed')
                replays.append(dict(policy_id=row['id'],phase=phase,accepted=met['accepted'],correct=met['correct'],status='MATCH'))
        t.save_tsv(a.output/'execucoes.tsv',replays)
        # Freeze before reading S target-level results or new sample.
        dev=tuple(result_frame(D,aug[tag],pols) for D,tag in zip(ds,('train','audit')))
        del ds,D2,raw,sc,aug;gc.collect()
        need(int(dev[0].loc[t.priority(dev[0]),'BASELINE_accept'].sum())==(7257 if a.uf=='GO' else 27373),'T baseline OOF replay')
        need(int(dev[1].loc[t.priority(dev[1]),'BASELINE_accept'].sum())==(1008 if a.uf=='GO' else 13321),'T baseline audit replay')
        reports(a,pols,dev,None,None,'V4U_FROZEN')
        terr=[];exp=[];side={};stop=None
        if a.uf=='SP':
            dest=a.p/'svd.joblib'
            if not dest.exists():shutil.copyfile(m.model_path(a,'g','svd.joblib'),dest)
            need(sha(dest)==sha(m.model_path(a,'g','svd.joblib')),'SVD pin')
        else:s.sidecars_go(a)
        # Ensure reserve inventory and expanded sample first, before profiles.
        try:
            iv=sample(a,plans,src)
            t.save_tsv(a.output/'amostragem.tsv',iv['rows']);t.save_tsv(a.output/'reserva.tsv',iv['reserve'])
            a.reserve_counts={z:{x['reason']:x['eligible_after_inventory'] for x in iv['reserve'] if x['scenario']==z} for z in plans}
            target_unknown=68000 if a.uf=='SP' else 205000
            viable=any(v.get('KNOWN',0)>=30000 and min(v.get('NATURAL',0),v.get('MASKED',0))>=target_unknown for v in a.reserve_counts.values())
            a.reserve_status='INVENTORY_CANDIDATE_REVIEW_REQUIRED' if viable else 'INSUFFICIENT_PER_WINDOW_FOR_PLANNED_HOMOLOGATION'
            held=a.p/'held90.parquet';need(held.is_file(),'reserve exclusion')
            old=[sp for sp in siv['samples'] if (a.sroot/'private'/'blocks'/sp['name']/'s_consolidated.json').is_file()]
            # Replay all completed V4S blocks; alternate new blocks to get new
            # evidence even under a time budget. Prioritize natural unknowns.
            old.sort(key=lambda sp:(0 if sp.get('scenario')=='TEST' and sp.get('reason')=='NATURAL' else
                1 if sp.get('reason')=='NATURAL' else 2,sp['name']))
            new=list(iv['samples'])
            a.planned_temporal=sum(x['groups'] for x in old);a.planned_expanded=sum(x['groups'] for x in new)
            queue=[]
            for i in range(max(len(old),len(new))):
                if i<len(old):queue.append((True,old[i]))
                if i<len(new):queue.append((False,new[i]))
            # Longitudinal analysis first, so it won't be starved by pair blocks.
            try:trajectory(a,plans)
            except t.BudgetStop:raise
            except Exception as err:
                log('U_TRAJECTORY_FAILED',type(err).__name__)
                t.atomic(a.output/'trajetorias_status.json',dict(status='FAILED',error_type=type(err).__name__))
            for previous,sp in queue:
                t.budget(a);name=sp['name'];prefix='S_' if previous else 'NEW_'
                log('U_BLOCK_START',a.uf,prefix+name,sp['groups'])
                dest=a.p/'results';dest.mkdir(exist_ok=True,mode=0o700);ck=dest/(prefix+name+'.joblib')
                rr=t.cache_read(a,ck)
                if rr is None:
                    z=sp['scenario'];pl=plans[z]
                    root=(a.sroot/'private'/'blocks'/name) if previous else (a.p/'blocks'/name)
                    root.mkdir(exist_ok=True,parents=True,mode=0o700)
                    if not previous and z not in side:side[z]=n.sidecars(a,pl) if a.uf=='GO' else f.sidecars(a,pl)
                    dd=go_data(a,root,sp,fr,pl,held,side.get(z),previous) if a.uf=='GO' else sp_data(a,root,sp,pol,idx,svd,pl,held,side.get(z),previous)
                    replay_check(a,dd,sp,fr,previous)
                    if not previous:
                        db=g.connect(a,a.output/'spill')
                        try:
                            for path0 in (root/'v3/pairs.parquet',root/'v4/features.parquet'):
                                need(r.scalar(db,f'SELECT count(*) FROM {b.pq([path0])} WHERE {g.bucket("ref")}>=90')==0,'reserve candidate contamination')
                        finally:db.close()
                    need(not set(dd['t'].truth)&set(dev[0].truth) and not set(dd['t'].truth)&set(dev[1].truth),'new/S target overlaps T DEV')
                    sc=augmented_scores(predict_models(a,dd,{z[0]:z for z in JOBS}))
                    rr=result_frame(dd,sc,pols,sp['partition'])
                    t.cache_save(a,ck,rr);del dd,sc;gc.collect()
                (terr if previous else exp).append(rr)
                tr=pd.concat(terr,ignore_index=True) if terr else None
                ex=pd.concat(exp,ignore_index=True) if exp else None
                need((tr is None or tr.truth.is_unique) and (ex is None or ex.truth.is_unique) and
                     (tr is None or ex is None or not set(tr.truth)&set(ex.truth)),'evaluation group overlap')
                reports(a,pols,dev,tr,ex,'V4U_RUNNING')
                log('U_BLOCK_DONE',a.uf,prefix+name,len(rr))
        except t.BudgetStop as err:stop=str(err)
        tr=pd.concat(terr,ignore_index=True) if terr else None;ex=pd.concat(exp,ignore_index=True) if exp else None
        b.verify(sources+src);need({str(x):sha(x) for x in marker}==hashes,'parent changed')
        reports(a,pols,dev,tr,ex,'V4U_BUDGET_STOP' if stop else 'V4U_COMPLETE',stop)
        log('U_FINAL',a.uf,a.output/'status.json')

def pack(root,out,limit=9_500_000):
    """Aggregate-only tar, exact required filenames; preserve full files locally.
    If aggregate TSV exceeds quota, keep pooled rows and prioritize supported
    strata, reporting how many rows were omitted. No private artifacts."""
    root=Path(root);out=Path(out);manifest=[];payload=[];used=0
    dirs=[root/f'pid_v4u_{uf}_20261226' for uf in ('go','sp')]
    for dr in dirs:
        for nm in REQ:
            need((dr/nm).is_file() and (dr/nm).stat().st_size>0,'required aggregate missing '+str(dr/nm))
        for nm in REQ+EXTRA+('trajetorias_status.json',):
            p0=dr/nm
            if not p0.is_file():continue
            data=p0.read_bytes();orig=len(data);rows=None;kept=None
            # Reserve per-TSV size; preserve all pooled rows where feasible.
            # Keep exact headers and explicit sampled/omitted counts in manifest.
            ceiling=1_000_000 if nm.endswith('.tsv') else 2_000_000
            if orig>ceiling and nm.endswith('.tsv'):
                rr=list(csv.DictReader(io.StringIO(data.decode()),delimiter='\t'));rows=len(rr)
                rr.sort(key=lambda r:(r.get('scenario','')!='ALL',r.get('scope','')!='ALL',
                    -int(float(r.get('groups') or r.get('episodes') or 0))))
                cut=io.StringIO();w=csv.DictWriter(cut,list(rr[0]) if rr else ['status'],delimiter='\t')
                w.writeheader();kept=0
                for row in rr:
                    w.writerow(row);kept+=1
                    if cut.tell()>ceiling:break
                data=cut.getvalue().encode()
            if orig>ceiling and not nm.endswith('.tsv'):
                # Status must stay intact, not silently truncated.
                need(nm!='status.json','status unexpectedly too large')
                data=json.dumps(dict(status='SUMMARIZED',original_bytes=orig,original_sha256=sha(p0),
                                     note='Complete aggregate kept locally; use status.json and metricas.tsv'),indent=2).encode()
            payload.append((dr.name+'/'+nm,data));used+=len(data)
            manifest.append(dict(path=dr.name+'/'+nm,original_bytes=orig,export_bytes=len(data),original_sha256=sha(p0),
                                 export_sha256=hashlib.sha256(data).hexdigest(),total_rows=rows,kept_rows=kept,summary=(data!=p0.read_bytes())))
    # Compression normally makes the archive much smaller than total TSV size.
    out.parent.mkdir(exist_ok=True,parents=True)
    tmp=out.with_name(out.name+'.tmp')
    def write():
        meta=json.dumps(dict(format='aggregate-only V4U',files=manifest,warning='No individual rows, models or private files. Full aggregates retained on bureta.'),indent=2).encode()
        with tarfile.open(tmp,'w:gz',compresslevel=7) as tar:
            for name,data in payload+[('EXPORT_MANIFEST.json',meta)]:
                item=tarfile.TarInfo(name);item.size=len(data);item.mode=0o600
                tar.addfile(item,io.BytesIO(data))
    write()
    if tmp.stat().st_size>limit:
        # Further reduce large TSVs, retaining headers and pooled rows first.
        for i,(nm,data) in enumerate(payload):
            if not nm.endswith('.tsv') or len(data)<100_000:continue
            rr=list(csv.DictReader(io.StringIO(data.decode()),delimiter='\t'));rows=len(rr)
            rr.sort(key=lambda r:(r.get('scenario','')!='ALL',r.get('scope','')!='ALL',
                    -int(float(r.get('groups') or r.get('episodes') or 0))))
            cut=io.StringIO();w=csv.DictWriter(cut,list(rr[0]) if rr else ['status'],delimiter='\t');w.writeheader();kept=0
            for row in rr:
                w.writerow(row);kept+=1
                if cut.tell()>100_000:break
            new=cut.getvalue().encode();payload[i]=(nm,new)
            row=manifest[i];row.update(total_rows=row['total_rows'] or rows,kept_rows=kept,export_bytes=len(new),
                export_sha256=hashlib.sha256(new).hexdigest(),summary=True)
        write()
    need(tmp.stat().st_size<=limit,'aggregate archive still too large; full results retained locally')
    os.replace(tmp,out);log('V4U_PACKED',out,out.stat().st_size)

def selftest():
    # Synthetic test: exact baseline VETO (and deliberate rejection of a
    # wrong natural candidate); independent group denominators; model stack;
    # confidence intervals; whole-cluster fragmentation; output whitelist.
    rng=np.random.default_rng(12);n0=3000;kn=np.arange(n0)%3==0
    why=np.where(kn,'KNOWN',np.where(np.arange(n0)%3==1,'NATURAL','MASKED'))
    tt=pd.DataFrame(dict(eid=['e'+str(i) for i in range(n0)],truth=['t'+str(i) for i in range(n0)],
        known=kn,unknown_reason=why,scenario='GATE',pcdts=[('012_ARU',)]*n0))
    xx=rng.normal(size=(n0,6)).astype(np.float32);xx[:,0]+=kn*6
    cc=pd.DataFrame(dict(ep=np.arange(n0),ref=np.where(kn,tt.truth,'candidate_'+tt.truth),good=kn,support=3,
        clinical=True,unique=True,gap=1.,pool=1.))
    accepted=kn.copy();accepted[1]=True
    refs=cc.ref.to_numpy(object);D=t.make_data(tt,cc,xx,[f'f{i}' for i in range(6)],(accepted,refs,kn.copy(),np.zeros(n0,bool)))
    sc={x:np.where(kn,.99,.01).astype(np.float32) for x in NAMES}
    ds=stack_data(D,sc);need(len(ds['names'])==50 and ds['X'].shape==(n0,50),'stack dimensions')
    pp=dict(id='VETO',experiment='HGB_FULL',policy=dict(mode='VETO',tier='TEST',rule='ALL',cut=.9,margin=0.),role='TEST')
    pols=[dict(id='BASELINE',experiment='BASELINE',policy=None,role='REFERENCE'),pp]
    frame=result_frame(D,sc,pols)
    rr,pc,vt=evaluate(SimpleNamespace(uf='SP'),frame,pols,'V4S_DIAGNOSTIC')
    need(rr[0]['wrong_natural']==1 and rr[1]['wrong_unknown']==0 and vt[0]['rejected_wrong']==1,'veto pairing')
    need(not rr[1]['strict_homologation'],'strict flag')
    z=cluster_stats([[0,1],[2,3]],['a','a','a','b'])
    need(z['mixed_clusters']==1 and z['people_split']==1 and z['recall_pairs']==1/3,'cluster grain')
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        for uf in ('go','sp'):
            r0=root/f'pid_v4u_{uf}_20261226';r0.mkdir()
            t.atomic(r0/'status.json',dict(status='SYNTHETIC'))
            for name in REQ[1:]:t.save_tsv(r0/name,rr)
            (r0/'private').mkdir();(r0/'private'/'secret.txt').write_text('NEVER EXPORT')
        out=root/'export.tar.gz';pack(root,out)
        with tarfile.open(out) as ar:
            need(len(ar.getnames())==11 and all('private' not in x for x in ar.getnames()),'archive whitelist')
    # Exercise actual five grouped folds, model, checkpoint read and held DEV.
    with tempfile.TemporaryDirectory() as tmp:
        a=SimpleNamespace(p=Path(tmp),msha='synthetic',uf='SP',ml_threads=2,trees=20,local_min=300,
            start=time.monotonic(),budget_min=10,min_free_gib=0,max_rss_gib=100)
        au=tt.copy();au['truth']='audit_'+au.truth;au['eid']='audit_'+au.eid;au['scenario']='CAL'
        c2=cc.copy();c2['ref']=np.where(kn,au.truth,'candidate_'+au.truth)
        A=t.make_data(au,c2,xx,D['names'])
        B=stack_data(A,sc)
        scores=t.experiment(a,ds,B,JOBS[1]);again=t.experiment(a,ds,B,JOBS[1])
        need(np.array_equal(scores['train'],again['train']) and len(scores['folds'])==5,'stack model/resume')
    log('SELFTEST_OK V4U: stack, five folds, replay, veto, cluster, aggregate export')

def run_safe(args):
    try:run(args)
    except t.BudgetStop as err:
        if not getattr(args,'status_owned',False):raise
        st=args.output/'status.json';old=t.readj(st) if st.exists() else {}
        old.update(status='V4U_BUDGET_STOP',reason=str(err),uf=args.uf,independent_test_required=True,
                   test_consumed=False,production_assignments=0)
        t.atomic(st,old);log('U_BUDGET_STOP',args.uf,str(err))
    except Exception as err:
        st=args.output/'status.json'
        if getattr(args,'status_owned',False) and st.exists() and args.output.is_dir():
            old=t.readj(st);old.update(status='V4U_FAILED',error_type=type(err).__name__,production_assignments=0,test_consumed=False,independent_test_required=True)
            t.atomic(st,old)
        raise

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--uf',choices=('GO','SP'));ap.add_argument('--output',type=Path)
    ap.add_argument('--budget-min',type=int,default=360);ap.add_argument('--memory',default='16GB')
    ap.add_argument('--ml-threads',type=int,default=10);ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--trees',type=int,default=120);ap.add_argument('--local-min',type=int,default=1200)
    ap.add_argument('--min-free-gib',type=float,default=5);ap.add_argument('--max-rss-gib',type=float,default=24)
    ap.add_argument('--known-cap',type=int,default=20000);ap.add_argument('--unknown-cap',type=int,default=40000)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--cluster-rows',type=int,default=200000)
    ap.add_argument('--self-test',action='store_true');ap.add_argument('--check-dependencies',action='store_true')
    ap.add_argument('--pack',type=Path);ap.add_argument('--pack-root',type=Path,default=ROOT)
    args=ap.parse_args();os.umask(0o077)
    if args.self_test:selftest();return
    if args.check_dependencies:legacy();log('DEPENDENCIES_OK V4U');return
    if args.pack:pack(args.pack_root,args.pack);return
    need(args.uf and args.output and args.output.resolve()==(ROOT/f'pid_v4u_{args.uf.lower()}_20261226').resolve(),'exact V4U output directory')
    need(10<=args.budget_min<=1440 and 1<=args.ml_threads<=10 and args.sql_threads==1 and 1000<=args.chunk<=10000
         and 1000<=args.cluster_rows<=500000 and 0<args.known_cap<=200000 and 0<args.unknown_cap<=500000
         and 3<=args.min_free_gib<=16 and 12<=args.max_rss_gib<=26,'arguments')
    # Optional NVMe spill uses the existing tested V4S wrapper configuration.
    # No changes to the machine or service configuration.
    if os.environ.get('V4S_FAST_SPILL'):
        legacy()
        import suslabx_pid_v4s_fastspill as fast
        import fcntl
        root,cap,res=fast.config()
        with (root/'.v4s_fastspill.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            with tempfile.TemporaryDirectory(prefix='v4u_',dir=root) as tmp:
                orig=g.orig_connect
                def connect(a,spill):
                    need(shutil.disk_usage(root).free>=(cap+res)*10**9,'NVMe free space')
                    dest=Path(tempfile.mkdtemp(prefix='duckdb_',dir=tmp))
                    c=orig(a,dest);c.execute(f"SET max_temp_directory_size='{cap}GB'").fetchall()
                    return c
                g.orig_connect=connect
                try:run_safe(args)
                finally:g.orig_connect=orig
    else:run_safe(args)
if __name__=='__main__':main()
