#!/usr/bin/env python3
"""V4Q consolidation, GO local ablations and SP frozen expansion.
All inputs are existing DEV caches or newly selected labelled DEV groups.
Independent reservations remain exclusions, never scored. No PID assignment.
GO fold models and policies are saved privately; external reports aggregate.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[_k]='1'
import argparse,contextlib,fcntl,gc,json,math,shutil,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np,pandas as pd
import suslabx_pid_v4p_rejeicao as p
o=p.o;n=o.n;m=n.m;g=n.g;b=n.b;d=n.d;e=n.e;f=n.f;l=m.l
need=n.need;sha=n.sha;log=n.log
P_PIN='ed5fb0a74fb5ed43db48ecc75d224ae911e8686129a529bbf8eb2474ee5b3a2c'
O_PIN=p.O_PIN;M_PIN=n.M_PIN
VIEWS={
 'FULL5':tuple(p.RANKS),
 'NO_PCDT':('COMPACT_HGB','RICH_HGB','RICH_RF','RICH_ET'),
 'NO_COMPACT':('RICH_HGB','RICH_RF','RICH_ET','PCDT_HGB'),
 'RICH3':('RICH_HGB','RICH_RF','RICH_ET'),
 'RF_ET':('RICH_RF','RICH_ET'),
 'HGB_RF':('RICH_HGB','RICH_RF'),
 'HGB_ET':('RICH_HGB','RICH_ET'),
}
ROOT=Path('/dados/abertos/suslabx/state/identity')
def init(a):
    a.root=ROOT;a.start=time.monotonic();a.p=a.output/'private'
    for key,name in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),
         ('v4b','pid_v4b_dev_20261218'),('v4c','pid_v4c_dev_20261220'),('v4d','pid_v4d_20261220'),
         ('v4e','pid_v4e_shift_20261221'),('v4f','pid_v4f_20261221'),('v4g','pid_v4g_20261222'),
         ('v4h','pid_v4h_20261223'),('v4j','pid_v4j_20261223'),('v4k','pid_v4k_20261223'),
         ('v4l','pid_v4l_20261223'),('v4n','pid_v4n_20261224'),('v4o','pid_v4o_20261224'),
         ('v4p','pid_v4p_20261224')]:setattr(a,key,ROOT/name)
    # Exact previously used V4E directory name, not the script name.
    a.v4e=ROOT/'pid_v4e_20261221'
    a.v4m=a.sp_pilot
    need(a.output and a.output.resolve().is_relative_to(ROOT.resolve()),'output must be state/identity child')
    parents=[getattr(a,k) for k in vars(a) if k.startswith('v') and isinstance(getattr(a,k),Path)]
    need(all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in parents),'new output only')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);a.p.mkdir(exist_ok=True,mode=0o700)
    b.connect=g.connect
def lock(stack,path,write=False):
    fd=stack.enter_context((path/'.lock').open('a' if write else 'rb'))
    fcntl.flock(fd,(fcntl.LOCK_EX if write else fcntl.LOCK_SH)|fcntl.LOCK_NB)
def set_manifest(a,fp):
    q=a.output/'manifest.json'
    if q.exists():need(e.loadj(q)==json.loads(json.dumps(fp)),'manifest mismatch; use same arguments or new output')
    else:e.atomic(q,fp)
    a.msha=sha(q)
def report(a,status,**kw):
    e.atomic(a.output/'status.json',dict(status=status,mode=a.mode,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        production_assignments=0,test_consumed=False,independent_test_required=True,**kw))
def expired(a):return time.monotonic()-a.start>=a.budget_min*60
def go_extra(a,blocks,plan,held):
    old=[z[3] for z in blocks];db=g.connect(a,a.output/'spill');out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    try:
        db.execute(f"CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM {b.pq([held])} UNION SELECT DISTINCT truth FROM {b.pq(old)}")
        _,tar,_,au=d.paths(a,plan)
        db.execute(f"""CREATE TEMP TABLE elig AS SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(au)} q USING(ref)
            WHERE q.ok AND NOT EXISTS(SELECT 1 FROM excluded x WHERE t.ref=x.ref)
              AND {g.bucket('t.ref')}<90
            QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4o_episode:'||t.eid),t.eid)=1""")
        available=int(db.execute('SELECT count(*) FROM elig').fetchone()[0]);sz=min(available,a.go_extra)
        paths=[]
        for i in range(0,sz,a.chunk):
            number=100+i//a.chunk;nm=f'FIT_C_M{number:03d}';sp=out/(nm+'.parquet');mark=sp.with_suffix('.json')
            q=f"SELECT eid,ref FROM elig ORDER BY hash('v4o_train:'||ref),ref LIMIT {min(a.chunk,sz-i)} OFFSET {i}"
            if mark.exists():
                z=e.loadj(mark);need(z['manifest']==a.msha and z['stat']==b.stat(sp),'additional sample checkpoint')
                need(db.execute(f'SELECT count(*) FROM (({q}) EXCEPT ALL SELECT * FROM {b.pq([sp])})').fetchone()[0]==0,'sample changed')
            else:b.copy(db,sp,q);e.atomic(mark,dict(manifest=a.msha,stat=b.stat(sp)))
            paths.append((nm,sp,min(a.chunk,sz-i)))
        if paths:
            files=[x[1] for x in paths]
            need(db.execute(f'SELECT count(*),count(DISTINCT ref) FROM {b.pq(files)}').fetchone()==(sz,sz),'additional group uniqueness')
            need(db.execute(f'SELECT count(*) FROM {b.pq(files)} JOIN excluded USING(ref)').fetchone()[0]==0,'additional group overlap')
        b.save_tsv(a.output/'amostragem.tsv',[dict(periodo='FIT_C',disponivel_novo=available,selecionado_novo=sz,grupos_historicos_origem=64188)])
        log('FIT_C_ADDITIONAL',sz,'/',available);return paths,available,sz
    finally:db.close()
def go_build(a,prior,plan,held,paths):
    extra=[]
    for nm,sp,nr in paths:
        out=a.p/'train'/nm;out.mkdir(parents=True,exist_ok=True,mode=0o700)
        if expired(a):return extra,False
        side=n.sidecars(a,plan);base,t,features,v3=g.pair_block(a,plan,sp,held,out/'v3',out/'v4',side,nr,True)
        x,y,diag=o.make_block(a,plan,sp,held,base,t,out/'pcdt')
        p.check_block(out/'pcdt',a.msha);p.check_block(out/'v3');p.check_block(out/'v4')
        extra.append(('HIST',nm,x,y,base,v3,features));log('ADDITIONAL_BLOCK',nm,diag)
    return extra,True
def qrule(t,name,margin):
    # VOTE3/VOTE5 are the historical names. For each ablation, use its own
    # majority/unanimity; never count a model that has been removed.
    if name=='VOTE3':return _p_rule(t,'ALL',margin)&t.votes.ge(t.voter_count//2+1).to_numpy(bool)
    if name=='VOTE5':return _p_rule(t,'ALL',margin)&t.votes.eq(t.voter_count).to_numpy(bool)
    return _p_rule(t,name,margin)
_p_rule=p.rule
def qtop(pairs,targets,scores,rich,members):
    z={v:scores[v] for v in members}
    z['ENSEMBLE']=np.mean(np.stack(list(z.values())),axis=0)
    with patch.object(p,'RANKS',tuple(members)):
        out,_=p.topframe(pairs,targets,z,rich,'ENSEMBLE')
    ret=out[p.KEEP].copy();ret['voter_count']=len(members);ret['gate_PAIR']=ret.score.to_numpy(float)
    return ret
def go_fold(a,pairs,targets,ap,at,rich,k):
    # No separate rejector in Q: fit on four of five folds. The held fold
    # alone estimates scores for calibration, and the historical V4N audit
    # is disjoint from all historical target groups.
    train=pairs[pairs.fold.ne(k)];ca=pairs[pairs.fold.eq(k)];ct=targets[targets.fold.eq(k)]
    au=ap[ap.fold.eq(k)];ut=at[at.fold.eq(k)]
    need(len(ct)>=800 and len(ut)>0,'missing fold')
    modfile=a.p/f'models_fold_{k}.joblib';models=g.cached(a,modfile)
    if models is None:
        models=p.rank_models(a,train,rich,k+24);g.save(a,modfile,models,fold=k,train_folds=[j for j in range(5) if j!=k])
    need(tuple(models)==p.RANKS,'rankers changed')
    sc=p.rank_predict(a,ca,models);sa=p.rank_predict(a,au,models)
    del models,train;gc.collect()
    out={}
    for label,members in VIEWS.items():
        out[label+'_CAL']=qtop(ca,ct,sc,rich,members)
        out[label+'_AUDIT']=qtop(au,ut,sa,rich,members)
    return out
def met(t,mask):
    return p.details(t,mask)
def assess_go(a,parts):
    metrics=[];front=[];silver=[];cohorts=[];ranking=[];policies=[];winner=None;silver_policies={}
    with patch.object(p,'rule',side_effect=qrule):
        for label,members in VIEWS.items():
            c=pd.concat([x[label+'_CAL'] for x in parts],ignore_index=True);u=pd.concat([x[label+'_AUDIT'] for x in parts],ignore_index=True)
            need(c.truth.is_unique and u.truth.is_unique and not set(c.truth)&set(u.truth),'group overlap')
            gold,fr,nscan,pooled=p.best_policy(c,'PAIR')
            policies.append(dict(view=label,members=','.join(members),gate='PAIR',scans=nscan,selected=bool(gold),
                policy=json.dumps(gold,sort_keys=True),pooled_only_policy=json.dumps(pooled,sort_keys=True)))
            if gold:
                key=(gold['cal_correct'],gold['min_cal_fold_accept'],-len(members),gold['cal_ci95_lower'])
                if winner is None or key>winner[0]:winner=(key,label,gold)
            for phase,t in [('CAL_POOLED',c),('AUDIT_V4N',u)]:
                for scenario,tt in [('ALL',t)]+list(t.groupby('scenario'))+[(f'FOLD_{k}',v) for k,v in t.groupby('fold')]:
                    kn=tt.known.to_numpy(bool);ok=tt.correct.to_numpy(bool);el=tt.eligible.to_numpy(bool)
                    ranking.append(dict(view=label,phase=phase,scenario=scenario,groups=len(tt),known=int(kn.sum()),
                        correct_top=int((kn&ok).sum()),correct_top_eligible=int((kn&ok&el).sum()),unknown_eligible=int((~kn&el).sum())))
                    ac=p.accept(tt,gold);metrics.append(dict(view=label,phase=phase,scenario=scenario,selected=bool(gold),**met(tt,ac)))
                for pr,pol in fr.items():
                    front.append(dict(view=label,phase=phase,target_precision=pr,policy=json.dumps(pol,sort_keys=True),**met(t,p.accept(t,pol))))
            extensions={}
            for pr in (.98,.99):
                ext=p.nested_silver(c,gold,pr)
                if ext is None:continue
                pol,_=ext;extensions[pr]=pol
                for phase,t in [('CAL_POOLED',c),('AUDIT_V4N',u)]:
                    gg=p.accept(t,gold);extra=p.accept(t,pol)&~gg
                    silver.append(dict(view=label,phase=phase,target_precision=pr,gold_correct=int((gg&t.correct.to_numpy()).sum()),policy=json.dumps(pol,sort_keys=True),**met(t,extra)))
            silver_policies[label]={str(pr):v for pr,v in extensions.items()}
            if gold:
                for pc,tt in u.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                    if len(tt)<100:continue
                    mask=p.accept(tt,gold)
                    cohorts.append(dict(view=label,pcdt=pc,layer='OURO_DEV',**met(tt,mask)))
                    for pr,pol in extensions.items():
                        cohorts.append(dict(view=label,pcdt=pc,layer='PRATA_'+str(pr),**met(tt,p.accept(tt,pol)&~mask)))
            b.save_tsv(a.output/'metricas.tsv',metrics);b.save_tsv(a.output/'politicas.tsv',policies)
            b.save_tsv(a.output/'ranking.tsv',ranking);b.save_tsv(a.output/'fronteira.tsv',front)
            b.save_tsv(a.output/'prata_incremental.tsv',silver);b.save_tsv(a.output/'pcdt.tsv',cohorts)
            log('CONSOLIDATE',label,gold['cal_correct'] if gold else 0)
    for name,data in [('prata_incremental',silver),('pcdt',cohorts),('fronteira',front)]:
        if not data:(a.output/(name+'.tsv')).write_text('status\nNO_QUALIFIED_POLICY\n')
    return None if winner is None else dict(view=winner[1],members=list(VIEWS[winner[1]]),gate='PAIR',policy=winner[2],silver_experimental=silver_policies.get(winner[1],{}),
        vote_rules={'VOTE3':'strict majority of active members','VOTE5':'unanimity of active members'})
def run_go(a):
    with contextlib.ExitStack() as stack:
        for path in (a.v4n,a.v4o,a.v4p):lock(stack,path)
        lock(stack,a.output,True)
        so=e.loadj(a.v4o/'status.json');sp=e.loadj(a.v4p/'status.json');mo=e.loadj(a.v4o/'manifest.json');mp=e.loadj(a.v4p/'manifest.json')
        need(so['status']=='V4O_COMPLETE' and sp['status']=='V4P_COMPLETE' and mo['code']==O_PIN and mp['code']==P_PIN and mp['parent']==sha(a.v4o/'manifest.json'),'GO parents')
        need((a.frequency,a.cap,a.recent)==(mo['frequency'],mo['cap'],mo['recent']),'match V4O route settings')
        need(not so['test_consumed'] and not sp['test_consumed'] and so['production_assignments']==sp['production_assignments']==0,'DEV only')
        v4p_metrics=pd.read_csv(a.v4p/'metricas.tsv',sep='\t')
        ref=v4p_metrics[(v4p_metrics.view=='ENSEMBLE')&(v4p_metrics.gate=='PAIR')&(v4p_metrics.scenario=='ALL')&(v4p_metrics.phase=='AUDIT_V4N')]
        need(len(ref)==1 and int(ref.iloc[0].correct)==813,'V4P reference')
        baseline=dict(accepted=int(ref.iloc[0].accepted),correct=int(ref.iloc[0].correct),wrong_known=int(ref.iloc[0].wrong_known),wrong_unknown=int(ref.iloc[0].wrong_unknown),recall=float(ref.iloc[0].recall),ci95_lower=float(ref.iloc[0].ci95_lower))
        prior=p.blocks(a);src=[b.stat(x) for _,_,x,y,f0,v,_ in prior for x in (x,y,f0,v)]
        cfg=e.loadj(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
        plan=dict(cfg['plans']['FIT_C_GO']);held=a.v4o/'private'/'held_train.parquet'
        hm=e.loadj(held.with_suffix('.json'));need(hm['manifest']==sha(a.v4o/'manifest.json') and hm['stat']==b.stat(held),'held provenance')
        # Old holdout and audit truths are exclusions, not prediction targets.
        extra_src=[b.checked(a.v2,x) for z in d.paths(a,plan) for x in z]+[b.stat(held)]
        fp=dict(code=sha(__file__),mode='GO',parent_o=sha(a.v4o/'manifest.json'),parent_p=sha(a.v4p/'manifest.json'),parent_status=sha(a.v4p/'status.json'),
            sources=src+extra_src,extra_plan=plan,go_extra=a.go_extra,chunk=a.chunk,negatives=a.negatives,
            members=VIEWS,rank_train_folds=4,frequency=a.frequency,cap=a.cap,recent=a.recent,memory=a.memory,threads=a.ml_threads)
        set_manifest(a,fp);report(a,'V4Q_GO_SAMPLING')
        paths,available,sz=go_extra(a,prior,plan,held);extra,done=go_build(a,prior,plan,held,paths)
        if not done:report(a,'V4Q_GO_BUDGET_STOP',stage='ADDITIONAL_BLOCKS',planned_extra=sz,complete_blocks=len(extra));return
        data,rich=p.load(a,prior+extra);pa,ta=data['HIST'];pu,tu=data['AUDIT']
        need(len(ta)==so['train_groups']+sz and len(tu)==so['audit_groups'],'training expansion counts')
        a.train_groups=len(ta);parts=[];report(a,'V4Q_GO_RUNNING',train_groups=len(ta),audit_groups=len(tu),additional_groups=sz,completed_folds=0)
        for k in range(5):
            cache=a.p/f'fold_{k}.joblib';old=g.cached(a,cache)
            if old is None:
                if expired(a):report(a,'V4Q_GO_BUDGET_STOP',stage='FOLDS',train_groups=len(ta),completed_folds=len(parts));return
                log('Q_GO_FOLD_START',k);old=go_fold(a,pa,ta,pu,tu,rich,k);g.save(a,cache,old)
            parts.append(old);report(a,'V4Q_GO_RUNNING',train_groups=len(ta),audit_groups=len(tu),additional_groups=sz,completed_folds=len(parts));log('Q_GO_FOLD_DONE',k)
        del data,pa,ta,pu,tu;gc.collect()
        report(a,'V4Q_GO_CALIBRATING',train_groups=a.train_groups,completed_folds=5,additional_groups=sz)
        winner=assess_go(a,parts);b.verify(src+extra_src)
        if winner:
            models=[a.p/f'models_fold_{k}.joblib' for k in range(5)]
            marks=[x.with_suffix('.json') for x in models]
            frozen=dict(manifest=a.msha,selection='CAL_POOLED only',winner=winner,models=[dict(fold=k,file=str(x),sha256=e.loadj(q)['sha256'],marker_sha256=sha(q)) for k,(x,q) in enumerate(zip(models,marks))])
            e.atomic(a.p/'frozen_policy.json',frozen)
        report(a,'V4Q_GO_COMPLETE',train_groups=a.train_groups,audit_groups=so['audit_groups'],additional_available=available,additional_groups=sz,
            completed_folds=5,winner=winner,reference_v4p=sp['selected_cal'],reference_v4p_audit=baseline,warning='Expanded historical DEV, rankers trained on 4/5 folds rather than V4P 3/5. V4N audit previously examined, not independent. Frozen policy is for future homologation, not production.')
def sample_membership(a,plan,hist,samples):
    # Only selected SP DEV episodes, never raw CNS values. Temporary map
    # of CID to PCDT, many memberships per episode allowed.
    q=a.p/'pcdt_membership.parquet';mark=q.with_suffix('.json')
    _,tar,_,_=g.pathset(a,plan,hist);src=[b.checked(a.v2,x) for x in tar]+[b.stat(x) for x in samples]
    fp=dict(manifest=a.msha,sources=src,cid_mapping=o.MAPPING_SOURCE_SHA256)
    if mark.exists():
        z=e.loadj(mark);need(z['fingerprint']==fp and z['stat']==b.stat(q),'membership checkpoint');return q
    db=g.connect(a,a.output/'spill')
    try:
        # Drain query results before changing registered relations (DuckDB).
        df=pd.DataFrame(list(o.CID_MAP.items()),columns=['cid','pcdt'])
        db.register('_map',df)
        try:db.execute('CREATE TEMP TABLE cid_map AS SELECT * FROM _map').fetchall()
        finally:db.unregister('_map')
        db.execute(f"CREATE TEMP TABLE target_pc AS SELECT t.eid,t.cids FROM {b.pq(tar)} t JOIN {b.pq(samples)} s ON t.eid=s.eid AND t.ref=s.ref")
        db.execute('CREATE TEMP TABLE mapped AS '+o.pcsql('target_pc','eid')).fetchall()
        b.copy(db,q,"SELECT t.eid,coalesce(p.pcdts,[]::VARCHAR[]) pcdts FROM target_pc t LEFT JOIN mapped p USING(eid)")
        need(db.execute('SELECT count(*),count(DISTINCT eid) FROM '+b.pq([q])).fetchone()==db.execute('SELECT count(*),count(*) FROM '+b.pq(samples)).fetchone(),'PCDT mapping grain')
        e.atomic(mark,dict(fingerprint=fp,stat=b.stat(q)));b.verify(src)
    finally:db.close()
    return q
def audit_pilot(a,samples,fp):
    sm=e.loadj(a.v4m/'manifest.json');ss=e.loadj(a.v4m/'status.json')
    need(sm['code']==M_PIN and ss['status']=='V4M_COMPLETE' and not ss['test_consumed'] and ss['production_assignments']==0,'SP pilot provenance')
    for key in ('parents','l','l_status','inventory','models','policies','feature_names','chunk','scenarios'):
        need(sm[key]==fp[key],'different V4M pilot: '+key)
    need(sm['groups']==20000 and sm['chunk']==10000 and sm['scenarios']==['CAL'],'unexpected pilot configuration')
    ctx=SimpleNamespace(msha=sha(a.v4m/'manifest.json'));parts=[];db=g.connect(a,a.output/'spill')
    try:
        for i in range(2):
            nm=f'CAL_M{i:03d}';src=a.v4m/'private'/'samples'/f'CAL_{i:03d}.parquet';smk=e.loadj(src.with_suffix('.json'))
            need(smk['manifest']==ctx.msha and smk['stat']==b.stat(src),'pilot sample checkpoint')
            new=samples[i];need(db.execute(f'SELECT count(*) FROM ((SELECT * FROM {b.pq([src])}) EXCEPT ALL SELECT * FROM {b.pq([new])})').fetchall()[0][0]==0,'pilot/new sample mismatch')
            need(db.execute(f'SELECT count(*) FROM {b.pq([src])}').fetchall()[0][0]==db.execute(f'SELECT count(*) FROM {b.pq([new])}').fetchall()[0][0],'pilot/new group counts')
            r=g.cached(ctx,a.v4m/'private'/'blocks'/nm/'result.joblib');need(r is not None and len(r)==10000,'missing pilot result')
            db.register('pilot_check',r[['eid','truth']])
            try:
                need(db.execute(f'SELECT count(*) FROM pilot_check p JOIN {b.pq([new])} q ON p.eid=q.eid AND p.truth=q.ref').fetchall()[0][0]==len(r),'pilot result identity mismatch')
            finally:db.unregister('pilot_check')
            parts.append(r);dst=a.p/'blocks'/nm/'result.joblib';dst.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
            cache=g.cached(a,dst)
            if cache is None:g.save(a,dst,r,imported_from=str(a.v4m),source_manifest=ctx.msha)
            else:need(cache.equals(r),'copied pilot result differs')
        need(m.metrics(pd.concat(parts,ignore_index=True))==ss['metrics']['CAL'],'pilot metrics replay')
    finally:db.close()
    # Reuse the already verified replay rather than rescore the LATE_CAL cache.
    old=a.v4m/'private'/'replay_late_cal'/'result.joblib';dst=a.p/'replay_late_cal'/'result.joblib'
    r=g.cached(ctx,old);need(r is not None,'pilot replay cache missing')
    dst.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    z=g.cached(a,dst)
    if z is None:g.save(a,dst,r,imported_from=str(a.v4m),source_manifest=ctx.msha)
    else:need(z.equals(r),'replay cache differs')
    log('PILOT_REUSED',sum(len(x) for x in parts));return ss
def sp_report(a,results,status):
    m_report(a,results,status.replace('V4M','V4Q_SP'))
    s=e.loadj(a.output/'status.json');s['scope']='SP AM FROZEN EXPANDED DEV';s['pilot_reused']=20000
    s['warning']='V4L frozen; previous pilot reused once. V4G hold_all excluded. Earlier versions may have exposed these DEV groups. No independent homologation or production. No SP silver threshold established.'
    e.atomic(a.output/'status.json',s)
m_report=m.report
def sp_cohorts(a,results,membership):
    db=g.connect(a,a.output/'spill')
    try:pc=db.execute('SELECT * FROM '+b.pq([membership])).fetchdf()
    finally:db.close()
    rows=[];pre=[]
    for z,parts in results.items():
        if not parts:continue
        t=pd.concat(parts,ignore_index=True).merge(pc,on='eid',how='left',validate='one_to_one');need(t.truth.is_unique,'SP group overlap')
        for lab in ('V4K','V4L'):
            a0=t.assign(correct=t[lab+'_correct'].astype(bool))
            pre.append(dict(scenario=z,model=lab,layer='OURO_DEV',**met(a0,a0[lab+'_accepted'].to_numpy(bool))))
            for cid,sub in a0.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                if len(sub)>=100:rows.append(dict(scenario=z,model=lab,pcdt=cid,layer='OURO_DEV',**met(sub,sub[lab+'_accepted'].to_numpy(bool))))
    b.save_tsv(a.output/'pcdt.tsv',rows);b.save_tsv(a.output/'camadas.tsv',pre)
    if not rows:(a.output/'pcdt.tsv').write_text('status\nNO_STRATUM_N100\n')
def run_sp(a):
    need(a.chunk==10000,'SP preserves original 10k shard boundaries')
    a.scenarios=['CAL'];a.groups=a.sp_groups
    parents=[a.v4g,a.v4h,a.v4j,a.v4k,a.v4l,a.v4m]
    with contextlib.ExitStack() as stack:
        for q in parents:lock(stack,q)
        lock(stack,a.output,True)
        js,ks,pins=l.establish(a);ls=e.loadj(a.v4l/'status.json');lm=e.loadj(a.v4l/'manifest.json')
        need(lm['code']==m.L_PIN and lm['parents']==pins and ls['status']=='V4L_COMPLETE' and ls['production_assignments']==0 and not ls['test_consumed'],'SP V4L provenance')
        a.gg=SimpleNamespace(msha=a.gsha);a.ll=SimpleNamespace(msha=sha(a.v4l/'manifest.json'));a.feature_names=pd.read_csv(a.v4l/'atributos.tsv',sep='\t').name.tolist()
        pol=m.freeze(a,js,ks,ls);inv=e.loadj(a.v4g/'private'/'inventory.json');need(inv['manifest']==a.gsha,'inventory');b.verify(inv['sources']);b.verify(inv['artifacts'])
        plans=g.setup(a);hist=g.history(a);need(plans==e.loadj(a.v4g/'manifest.json')['plans'],'plan changed')
        fp=dict(code=sha(__file__),mode='SP',parents=pins,l=a.ll.msha,l_status=sha(a.v4l/'status.json'),inventory=sha(a.v4g/'private'/'inventory.json'),
            models=a.model_markers,policies=pol,feature_names=a.feature_names,groups=a.groups,chunk=a.chunk,scenarios=a.scenarios,memory=a.memory,
            sql_threads=a.sql_threads,ml_threads=a.ml_threads,pilot=sha(a.v4m/'manifest.json'),pilot_status=sha(a.v4m/'status.json'),mapping=o.MAPPING_SOURCE_SHA256)
        # JSON normalizes tuples in current frozen policy to same structure as old manifest.
        fp=json.loads(json.dumps(fp));set_manifest(a,fp)
        report(a,'V4Q_SP_PREPARED')
        samples,held=m.sample(a,plans,hist,inv);need(len(samples['CAL'])>=2,'SP pilot sample insufficient')
        audit_pilot(a,samples['CAL'],fp)
        m.replay(a,pol,ks,ls)
        svd=m.load(a,'g','svd.joblib');dst=a.p/'svd.joblib'
        if not dst.exists():shutil.copyfile(m.model_path(a,'g','svd.joblib'),dst)
        need(sha(dst)==sha(m.model_path(a,'g','svd.joblib')),'SVD checksum')
        idx=e.loadj(a.v4g/'private'/'rank_index.json');need(idx['manifest']==a.gsha,'rank index');b.verify(idx['files'])
        # Identical sample, identical masks and frozen inference. Imported
        # pilot results are verified and skipped by the original evaluator.
        with patch.object(m,'report',side_effect=sp_report):
            rr,stop=m.evaluate(a,plans,hist,samples,held,pol,svd,idx)
        membership=sample_membership(a,plans['CAL'],hist,samples['CAL'])
        sp_cohorts(a,rr,membership)
        sp_report(a,rr,'V4Q_SP_BUDGET_STOP' if stop else 'V4Q_SP_COMPLETE')
def selftest():
    t=pd.DataFrame(dict(eligible=True,margin=.1,votes=[1,2,3,3],voter_count=[2,2,3,5],pool=1,bg=0,same_reg=1,same_med=1,same_cnes=1,r_cep_overlap_n=1))
    need(qrule(t,'VOTE3',.05).tolist()==[False,True,True,True],'majority')
    need(qrule(t,'VOTE5',.05).tolist()==[False,True,True,False],'unanimity')
    need(set(VIEWS['FULL5'])==set(p.RANKS) and all(set(x)<=set(p.RANKS) for x in VIEWS.values()),'ablation roster')
    # Regression: fully consume scalar results before register/unregister.
    import duckdb
    db=duckdb.connect()
    try:
        need(db.execute('SELECT count(*) FROM range(3)').fetchall()[0][0]==3,'scalar result')
        db.register('probe',pd.DataFrame({'eid':[1,2],'truth':[3,4]}))
        need(db.execute('SELECT count(*) FROM probe').fetchall()[0][0]==2,'registered count')
        db.unregister('probe')
        db.register('_map',pd.DataFrame({'cid':['A'],'pcdt':['P']}))
        db.execute('CREATE TEMP TABLE cid_map AS SELECT * FROM _map').fetchall()
        db.unregister('_map')
        need(db.execute('SELECT count(*) FROM cid_map').fetchall()[0][0]==1,'mapping')
    finally:db.close()
    log('SELFTEST_OK V4Q: ablations, vote semantics and drained DuckDB results')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--mode',choices=('GO','SP'));ap.add_argument('--output',type=Path)
    ap.add_argument('--go-extra',type=int,default=17324);ap.add_argument('--sp-groups',type=int,default=151598)
    ap.add_argument('--sp-pilot',type=Path,default=ROOT/'pid_v4m_piloto_20261224')
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--frequency',type=int,default=128);ap.add_argument('--cap',type=int,default=64);ap.add_argument('--recent',type=int,default=3)
    ap.add_argument('--negatives',type=int,default=16);ap.add_argument('--memory',default='22GB');ap.add_argument('--ml-threads',type=int,default=10);ap.add_argument('--sql-threads',type=int,default=1)
    ap.add_argument('--budget-min',type=int,default=480);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(p.__file__)==P_PIN and sha(o.__file__)==O_PIN and sha(n.__file__)==o.N_PIN and sha(m.__file__)==M_PIN,'parent code pins')
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:selftest();return
    need(a.mode and a.output and 0<=a.go_extra<=100000 and 20000<=a.sp_groups<=250000 and a.chunk==10000 and 10<=a.budget_min<=1440 and 1<=a.ml_threads<=10 and a.sql_threads==1,'args')
    init(a)
    if a.mode=='GO':run_go(a)
    else:run_sp(a)
if __name__=='__main__':main()
