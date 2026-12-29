#!/usr/bin/env python3
"""V5C: close SP's experimental native ledger and diagnose long-window DEV.
Read-only V5A/V5B inputs. TEST-named real targets are unlabelled V5A
sentinels, NOT independent labelled TEST. No source/PSQL writes or promotion.
"""
import argparse, contextlib, csv, fcntl, gc, hashlib, json, math, os, shutil, tarfile, tempfile, time, traceback
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import suslabx_pid_v5b_overnight as b
import suslabx_pid_v5b_distribuido as d5
import numpy as np
import pandas as pd
from threadpoolctl import threadpool_limits

v=b.v
need,log,q,pq,read,stat,sha,atomic=(v.need,v.log,v.q,v.pq,v.read,v.stat,v.sha,v.atomic)
A=b.A5
B=b.ROOT/'pid_v5b_20261227'
C=b.ROOT/'pid_v5c_20261228'
P=Path('/var/tmp/erlen_v5c_pipeta_ferre')
OLD=d5.WORK
PIN_B='049e801dc2c8c8fae655b115f55358e5975f27364571276075bf67863055da1e'
PIN_D='3d1653af320150fcf36ef95041d0818becdc63aaf0e46186746863e6e3dd0818'
EXPECTED_ROWS=174610839
EXPECTED_GROUPS=5582243
EXPECTED_MONTHS=224
GROUP_STATUS=dict(production_assignments=0,independent_test_required=True,test_consumed=False,precision_real=None)

def bind(p,fp):
    fp=json.loads(json.dumps(fp,sort_keys=True))
    if p.exists():need(read(p)==fp,'manifest mismatch: '+str(p))
    else:atomic(p,fp)
    return sha(p)

def update(a,state,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=state,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
           budget_minutes=a.budget_min,**GROUP_STATUS,**a.progress))

def check_preds(db,paths):
    return v.rows(db,f"""SELECT count(*) grupos,count(DISTINCT eid) distintos,
        count(*) FILTER(WHERE with_candidate) com_candidato,
        count(*) FILTER(WHERE conflict) conflito,count(m_ref) m,count(screen_ref) screen,count(prata_ref) prata,
        count(*) FILTER(WHERE conflict AND (m_ref IS NOT NULL OR screen_ref IS NOT NULL OR prata_ref IS NOT NULL)) conflito_com_vinculo,
        count(*) FILTER(WHERE (m_ref IS NOT NULL AND NOT regexp_full_match(m_ref,'[0-9a-f]{{64}}'))
          OR (screen_ref IS NOT NULL AND NOT regexp_full_match(screen_ref,'[0-9a-f]{{64}}'))
          OR (prata_ref IS NOT NULL AND NOT regexp_full_match(prata_ref,'[0-9a-f]{{64}}'))) ref_invalida
        FROM {pq(paths)}""")[0]

def annotation_sql(base,monthly,month):
    # Exactly the original final ledger grain. SP clustering was not run:
    # do not imply a G candidate exists. No SCREEN/PRATA -> main PID.
    return f"""SELECT b.*,CASE WHEN pr.eid IS NULL THEN 'NAO_ELEGIVEL_V4'
            WHEN pr.conflict THEN 'VETO_CONFLITO' WHEN pr.m_ref IS NOT NULL THEN 'M_CANDIDATO'
            ELSE 'ABSTENCAO' END status_modelo,
        CASE WHEN pr.m_ref IS NOT NULL THEN 'M' ELSE b.classe_base END classe_experimental,
        CASE WHEN pr.m_ref IS NOT NULL THEN 'R_'||pr.m_ref ELSE b.pid_base END pid_experimental,
        CASE WHEN pr.m_ref IS NOT NULL THEN 'EXPERIMENTAL_SEM_HOMOLOGACAO' ELSE 'BASE' END nivel_confianca,
        CASE WHEN pr.screen_ref IS NOT NULL THEN 'R_'||pr.screen_ref END pid_screen,
        CASE WHEN pr.prata_ref IS NOT NULL THEN 'R_'||pr.prata_ref END pid_prata,
        pr.m_score score_m,pr.m_margin margem_m,pr.screen_score score_screen,pr.prata_score score_prata,
        NULL::VARCHAR pid_g_diagnostico
        FROM {pq([base])} b LEFT JOIN (SELECT * FROM {monthly} WHERE month_id={int(month)}) pr USING(eid)"""

def monthly_qc(db,dest):
    return v.rows(db,f"""SELECT uf,competencia,pcdt,classe_experimental classe,status_modelo status,
        count(*)::BIGINT registros,count(*) FILTER(WHERE ausente) ausentes,
        count(*) FILTER(WHERE ref_ok) originais,
        count(*) FILTER(WHERE status_modelo<>'NAO_ELEGIVEL_V4') registros_avaliados,
        count(*) FILTER(WHERE classe_experimental='M') m,
        count(pid_screen) screen,count(pid_prata) prata,
        count(DISTINCT pid_experimental) pids_distintos_na_celula
        FROM {pq([dest])} GROUP BY ALL ORDER BY 1,2,3,4,5""")

def count_assert(db,base,dest):
    nb=db.execute(f'SELECT count(*) FROM {pq([base])}').fetchone()[0]
    r=db.execute(f"""SELECT count(*),count(DISTINCT row_id),count(pid_experimental),
       count(*) FILTER(WHERE classe_base IN ('ORIGINAL','C') AND pid_base IS DISTINCT FROM pid_experimental),
       count(*) FILTER(WHERE classe_experimental='M' AND NOT coalesce(ausente AND pa_ok AND classe_base IN ('S','U'),false)),
       count(*) FILTER(WHERE status_modelo<>'NAO_ELEGIVEL_V4' AND NOT coalesce(ausente AND pa_ok,false))
       FROM {pq([dest])}""").fetchone()
    need(r[:3]==(nb,nb,nb) and r[3:]==(0,0,0),'row grain, original preservation or eligible contract')
    return nb

def matching_manifest(path,current):
    m=read(path)
    keys=('uf','plans','policies','frozen','held','policy_manifest','model_markers','sources','chunk')
    need(all(k in m and m[k]==json.loads(json.dumps(current[k])) for k in keys),
         'incompatible frozen model manifest: '+str(path))
    return sha(path)

def valid_prediction(root,sp,msha,pols):
    folder=root/'blocks'/sp['name'];mark=folder/'prediction.json';p=folder/'predictions.parquet'
    if not mark.exists():return None
    need(v.done(mark,dict(manifest=msha,profile=stat(sp['profile']),sample=stat(sp['path']),policies=pols)),
         'prediction provenance')
    need(read(mark)['files']==[stat(p)],'unexpected prediction artifact')
    return p

def replay(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols,index):
    # Baseline and indexed versions run in separate new output folders,
    # both with the same frozen model and original FAST semantics.
    folder=b.safe_dir(a.output/'private'/'reference_replay')
    ref=SimpleNamespace(**vars(c));ref.output=folder;ref.p=b.safe_dir(folder/'private')
    ref.msha=bind(folder/'manifest.json',dict(main=c.msha,scenario=sp['scenario'],block=sp['name'],mode='REFERENCE_FAST'))
    dst=ref.p/'svd.joblib';src=c.p/'svd.joblib'
    if not dst.exists():shutil.copyfile(src,dst)
    need(sha(dst)==sha(src),'replay SVD changed')
    dest=c.p/'blocks'/sp['name'];before=ref.p/'blocks'/sp['name'];mark=dest/'v5c_replay.json'
    if mark.exists():
        r=read(mark);v.verify(r['files']);need(r['summary']['pass_equivalence'],'previous replay failed')
        return r['summary']
    db=b.con(a,memory='4GB')
    try:index.check_target(db,sp['path'])
    finally:db.close()
    log('REFERENCE_REPLAY_START',sp['name'],sp['groups'])
    clock=time.monotonic();v.infer_block(a,ref,u,sp,pl,held,side,fr,chain,idx,svd,pols)
    base_seconds=time.monotonic()-clock
    log('INDEXED_REPLAY_START',sp['name'])
    clock=time.monotonic()
    with index.accelerated():v.infer_block(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
    new_seconds=time.monotonic()-clock
    files=[];details={}
    db=b.con(a,memory='4GB')
    try:
        for name,keys in (('v3/pairs.parquet',['eid','ref']),('v3/targets.parquet',['eid']),
                          ('v4/features.parquet',['eid','ref']),('v4/targets.parquet',['eid']),('predictions.parquet',['eid'])):
            p1,p2=before/name,dest/name
            need(p1.exists() and p2.exists(),'missing replay artifact')
            files.extend((stat(p1),stat(p2)));details[name]=b.compare(db,p1,p2,keys)
    finally:db.close()
    r=dict(uf='SP',block=sp['name'],groups=sp['groups'],base_seconds=base_seconds,index_seconds=new_seconds,
           pass_equivalence=all(x['equivalent'] for x in details.values()),
           differences=sum(x['differences'] for x in details.values()),
           max_float_diff=max(x['max_float_diff'] for x in details.values()))
    atomic(mark,dict(summary=r,files=files,details=details))
    v.save_tsv(a.output/'SP_replay.tsv',[r]);log('REPLAY_DONE',r)
    need(r['pass_equivalence'],'TEST-scenario index replay failed')
    return r

def source_union(a,c,iv,fp,pols):
    roots=[A/'private/inference/SP',B/'private/inference/SP',c.output]
    shas=[matching_manifest(x/'manifest.json',fp) for x in roots]
    found=[];missing=[];n=[0,0,0];blocks=[0,0,0]
    for sp in iv['samples']:
        picks=[valid_prediction(x/'private',sp,msha,pols) for x,msha in zip(roots,shas)]
        # A5 and B5 replay duplicates have already passed exact V5B comparison.
        # Never allow a previously completed block to be superseded by V5C.
        if picks[2] is not None and any(picks[:2]):raise RuntimeError('unexpected overlap V5C')
        k=next((i for i,x in enumerate(picks) if x is not None),None)
        if k is None:missing.append(sp);continue
        n[k]+=sp['groups'];blocks[k]+=1;found.append(picks[k])
    need(n[0]==3100000 and blocks[0]==310 and n[1]==2342170 and blocks[1]==235,'A5/B5 completed inventory changed')
    return found,missing,n,blocks

def consolidate(a,c,iv,paths,basepaths):
    update(a,'V5C_RUNNING',phase='RECONCILE',completed_groups=iv['eligible'],completed_blocks=len(paths))
    predstats=[stat(x) for x in paths]
    profstats=[stat(x) for x in iv['profiles']]
    fpr=dict(preds=predstats,profiles=profstats,inventory=stat(A/'private/inference/SP/private/target_inventory.json'),
             base=iv['fingerprint']['base'],manifest=c.msha)
    priv=b.safe_dir(a.output/'private')
    sig=bind(priv/'ledger_inputs.json',fpr)
    work=b.safe_dir(a.cache/'v5c_ledger');dbpath=work/'monthly.duckdb';mk=work/'complete.json'
    # Manifest in NVMe also protects reuse when an earlier execution stopped.
    bind(work/'manifest.json',dict(inputs=sig))
    if mk.exists():
        old=read(mk);need(old['inputs']==sig and old['db']==stat(dbpath),'changed consolidated DB')
    db=None
    try:
        if not mk.exists():
            db=b.con(a,dbpath,threads=3,memory='12GB')
            log('MERGE_START',len(paths),iv['eligible'])
            # Transactional tables: restarting resumes at the last committed step.
            db.execute('CREATE TABLE IF NOT EXISTS steps(name VARCHAR PRIMARY KEY)').fetchall()
            def step(name,sql):
                if db.execute('SELECT count(*) FROM steps WHERE name=?',[name]).fetchone()[0]:return
                b.guard(a);log('MERGE_STEP',name)
                db.execute('BEGIN').fetchall()
                try:
                    db.execute(sql).fetchall()
                    db.execute('INSERT INTO steps VALUES (?)',[name]).fetchall()
                    db.execute('COMMIT').fetchall()
                except BaseException:
                    db.execute('ROLLBACK').fetchall();raise
                db.execute('CHECKPOINT').fetchall()
            step('pred',f'CREATE TABLE pred AS SELECT * FROM {pq(paths)}')
            step('prof',f'CREATE TABLE prof AS SELECT eid,m0,m1,n_am,ref FROM {pq(iv["profiles"])}')
            n,nd,bad,nr=db.execute("""SELECT count(*),count(DISTINCT eid),
                  count(*) FILTER(WHERE ref IS DISTINCT FROM 'UNLABELLED_V5A:'||eid OR m0 IS NULL OR m1 IS NULL OR m1<m0 OR n_am IS NULL OR n_am<=0),
                  sum(n_am) FROM prof""").fetchone()
            need(n==nd==iv['eligible']==EXPECTED_GROUPS and not bad,'profile population')
            pn,pd=db.execute('SELECT count(*),count(DISTINCT eid) FROM pred').fetchone()
            need(pn==pd==n,'prediction population')
            need(db.execute('SELECT count(*) FROM prof ANTI JOIN pred USING(eid)').fetchone()[0]==0,'prediction coverage')
            need(db.execute('SELECT count(*) FROM pred ANTI JOIN prof USING(eid)').fetchone()[0]==0,'outside eligibility')
            step('monthly',"""CREATE TABLE monthly AS SELECT pr.*,r.month_id
                FROM pred pr JOIN prof f USING(eid)
                CROSS JOIN LATERAL range(CAST(f.m0 AS BIGINT),CAST(f.m1 AS BIGINT)+1) r(month_id)
                ORDER BY month_id,eid""")
            db.execute('CHECKPOINT').fetchall()
            totals=check_preds(db,paths)
            need(totals['grupos']==totals['distintos']==EXPECTED_GROUPS and totals['conflito_com_vinculo']==totals['ref_invalida']==0,'prediction eligibility/conflict')
            totals['registros_elegiveis']=int(nr)
        else:totals=old['totals']
    finally:
        if db is not None:db.close()
    if not mk.exists():atomic(mk,dict(inputs=sig,db=stat(dbpath),totals=totals))
    update(a,'V5C_RUNNING',phase='FINAL_LEDGER',prediction_totals=totals)
    v.save_tsv(a.output/'SP_prediction_totals.tsv',[totals])
    # Read-only attachment: prevents mutation of the sealed NVMe database.
    db=b.con(a,threads=3,memory='8GB')
    root=b.safe_dir(priv/'final'/'SP')
    try:
        db.execute('ATTACH '+q(dbpath)+' AS ledger (READ_ONLY)').fetchall()
        rows=[];pc=[]
        for base in sorted(basepaths,reverse=True):
            b.guard(a)
            comp=base.parent.name;dest=root/comp/'rows.parquet';mark=dest.parent/'done.json'
            ff=dict(inputs=sig,base=stat(base),month=comp,policy='FROZEN_M_NO_SP_G')
            if mark.exists():
                need(v.done(mark,ff),'final checkpoint');ck=read(mark);qc=ck['qc'];nb=ck['row_count']
            else:
                log('FINAL_START SP',comp)
                v.copy(db,dest,annotation_sql(base,'ledger.monthly',v.mi(comp)))
                nb=count_assert(db,base,dest)
                qc=monthly_qc(db,dest)
                need(sum(x['registros'] for x in qc)==nb,'QC reconciliation')
                atomic(mark,dict(fingerprint=ff,files=[stat(dest)],row_count=nb,qc=qc))
                log('FINAL_DONE SP',comp,nb)
            rows.append(dict(uf='SP',competencia=comp,registros=nb,registros_avaliados=sum(x['registros_avaliados'] for x in qc),
                             m=sum(x['m'] for x in qc),screen=sum(x['screen'] for x in qc),prata=sum(x['prata'] for x in qc),status='DONE'))
            pc.extend(qc)
            v.save_tsv(a.output/'SP_competencias.tsv',rows)
            if len(rows)%8==0 or len(rows)==len(basepaths):
                v.save_tsv(a.output/'SP_experimental_pcdt.tsv',pc)
                update(a,'V5C_RUNNING',competencias_final=len(rows),registros_final=sum(x['registros'] for x in rows))
        n=sum(x['registros'] for x in rows)
        need(len(rows)==EXPECTED_MONTHS and n==EXPECTED_ROWS,'native partition/row count')
        need(sum(x['registros_avaliados'] for x in rows)==totals['registros_elegiveis'],'eligible native row count')
        # Count records per episode as a separate invariant (not only global sum).
        finalpaths=[root/x['competencia']/'rows.parquet' for x in rows]
        wrong=db.execute(f"""WITH observed AS (
              SELECT eid,count(*) n FROM {pq(finalpaths)} WHERE status_modelo<>'NAO_ELEGIVEL_V4' GROUP BY eid)
            SELECT count(*) FROM observed o FULL OUTER JOIN ledger.prof p USING(eid)
            WHERE o.n IS DISTINCT FROM p.n_am""").fetchone()[0]
        need(wrong==0,'native episode row count mismatch')
        v.verify(predstats+profstats+iv['fingerprint']['base'])
        need(stat(dbpath)==read(mk)['db'],'ledger changed')
        # Per-PCDT all-period totals; distinct counts within a cell are NOT added.
        import collections
        agg=collections.defaultdict(lambda:collections.defaultdict(int))
        for x in pc:
            z=agg[(x['uf'],x['pcdt'],x['classe'],x['status'])]
            for col in ('registros','ausentes','originais','registros_avaliados','m','screen','prata'):z[col]+=x[col]
        v.save_tsv(a.output/'SP_pcdt_resumo.tsv',[dict(uf=k[0],pcdt=k[1],classe=k[2],status=k[3],**x) for k,x in sorted(agg.items())])
        update(a,'V5C_SP_COMPLETE_EXPERIMENTAL',phase='COMPLETE',competencias_final=len(rows),registros_final=n,
               competencias_sem_fonte=4,sp_g_clustering='NOT_RUN',go='V5A_COMPLETE_UNCHANGED',
               registros_m=sum(x['m'] for x in rows),registros_screen=sum(x['screen'] for x in rows),registros_prata=sum(x['prata'] for x in rows))
    finally:db.close()

def bureta(a):
    need(os.uname().nodename.split('.')[0]=='bureta','bureta required')
    need(read(B/'status.json')['phases']['SP_INDEX']['status']=='LATE_STAGED','V5B not closed')
    need(all(x['pass_equivalence'] for x in read(B/'status.json')['phases']['SP_INDEX']['benchmark']),'V5B indexed replay')
    old=A/'private/inference/SP/private'
    iv=read(old/'target_inventory.json');v.verify(iv['artifacts']);v.verify(iv['fingerprint']['base'])
    need(iv['eligible']==EXPECTED_GROUPS,'target inventory differs')
    basepaths=[Path(x[0]) for x in iv['fingerprint']['base']]
    need(len(basepaths)==EXPECTED_MONTHS and all(x.parent.parent==A/'private/base/SP' for x in basepaths),'base inventory')
    a.code=sha(__file__);a.chunk=10000;a.sql_threads=1;a.light_memory='4GB';a.go_min=a.budget_min
    a.msha=bind(a.output/'manifest.json',dict(code=a.code,v5a=sha(A/'manifest.json'),v5b=sha(B/'manifest.json'),
                v5b_status=sha(B/'status.json'),inventory=sha(old/'target_inventory.json'),scope='SP_NATIVE_EXPERIMENTAL',
                chunk=a.chunk,index_shards=a.index_shards))
    b.fast.install()
    c,u,plans,held,fr,chain,idx,svd,pols,fp=v.configure_model(a,'SP')
    c.budget_min=a.budget_min;c.start=a.start
    paths,missing,n,blocks=source_union(a,c,iv,fp,pols)
    pending=[x for x in iv['samples'] if x['scenario']=='TEST']
    need(len(pending)==15 and sum(x['groups'] for x in pending)==140073 and all(x['scenario']=='TEST' for x in missing),
         'unexpected remaining target scenarios')
    update(a,'V5C_RUNNING',phase='INFERENCE',completed_groups=sum(n),completed_blocks=sum(blocks),planned_groups=EXPECTED_GROUPS,planned_blocks=560,
           reused_groups=n[0]+n[1],remaining_groups=EXPECTED_GROUPS-sum(n),scope='SP AM native; TEST-labelled windows are real sentinel inference')
    # The same temporal triage originally computed for the exact inventory.
    tri=read(old/'fast_temporal.json')
    need(tri['fingerprint']['manifest']==sha(A/'private/inference/SP/manifest.json')
         and tri['fingerprint']['inventory']==stat(old/'target_inventory.json')
         and tri['fingerprint']['wrapper']==sha(b.fast.__file__),'original triage provenance')
    for stats in tri['fingerprint']['anchors'].values():v.verify(stats)
    c.fast_temporal={x['block']:x for x in tri['blocks']}
    need(all(c.fast_temporal[x['name']]['groups']==x['groups'] for x in pending),'triage groups')
    replay_spec=next((x for x in pending if not c.fast_temporal[x['name']]['skip_all']),None)
    if missing or not (a.output/'SP_replay.tsv').exists():
        need(replay_spec is not None,'no actual TEST replay')
        pl=plans['TEST'];side=u.f.sidecars(c,pl);index=b.HistoricalIndex(a,c,u,pl,held,side)
        info=index.build();v.save_tsv(a.output/'SP_indice_test.tsv',[info])
        with contextlib.ExitStack() as st:
            oldconn=u.g.orig_connect
            tmp=Path(st.enter_context(tempfile.TemporaryDirectory(prefix='v5c_query_',dir=a.cache)))
            def factory(ctx,spill):
                b.guard(a);td=Path(tempfile.mkdtemp(dir=tmp));db=oldconn(ctx,td)
                db.execute("SET max_temp_directory_size='120GB'").fetchall();return db
            st.enter_context(patch.object(u.g,'orig_connect',side_effect=factory))
            r=replay(a,c,u,replay_spec,pl,held,side,fr,chain,idx,svd,pols,index)
            v.save_tsv(a.output/'SP_replay.tsv',[r])
            with index.accelerated():
                for sp in pending:
                    b.guard(a)
                    if valid_prediction(c.p,sp,c.msha,pols) is not None:continue
                    log('V5C_SCORE_START SP',sp['name'],sp['groups'])
                    v.infer_block(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
                    _,mn,nn,bb=source_union(a,c,iv,fp,pols)
                    update(a,'V5C_RUNNING',completed_groups=sum(nn),completed_blocks=sum(bb),remaining_groups=sum(x['groups'] for x in mn))
    paths,missing,n,blocks=source_union(a,c,iv,fp,pols)
    need(not missing and sum(n)==EXPECTED_GROUPS and sum(blocks)==560,'inference not complete')
    v.save_tsv(a.output/'SP_reuso.tsv',[dict(version=z,groups=nn,blocks=bb) for z,nn,bb in zip(('V5A','V5B','V5C'),n,blocks)])
    consolidate(a,c,iv,paths,basepaths)
    # Preserve the closed ledger; optional G map remains a separate diagnostic
    # work product (no rewriting final rows and no automatic G promotion).
    if a.deadline-time.monotonic()>=90*60:
        note='PENDING'
        try:
            b.guard(a);update(a,'V5C_SP_LEDGER_COMPLETE_G_DIAGNOSTIC',phase='G_DIAGNOSTIC',sp_g_clustering='RUNNING')
            log('SP_G_DIAGNOSTIC_START')
            with patch.object(v,'con',side_effect=lambda ctx,folder,memory=None:b.con(a,threads=3,memory=memory)):
                cl=v.cluster(a,c,u,iv,paths)
            if cl is not None:
                v.verify(read(c.p/'clusters.json')['files'])
                note='COMPLETE_SEPARATE_PRIVATE_MAP'
            else:note='BUDGET_STOP'
        except (b.Budget,b.t.BudgetStop,KeyboardInterrupt):note='BUDGET_STOP'
        except Exception as ex:
            note='FAILED_'+type(ex).__name__;traceback.print_exc()
        update(a,'V5C_SP_COMPLETE_EXPERIMENTAL',phase='COMPLETE',sp_g_clustering=note)

# ---- Pipeta: ranker reuse, no new fitting and no reserve access ----
def leaders(D,scores):
    n=len(D['t']);ep=D['ep'];p=np.asarray(scores,float)
    order=np.lexsort((np.arange(len(ep)),-p,ep));ee=ep[order]
    out=np.full(n,-1,dtype=np.int64)
    if len(ee):
        first=np.r_[True,ee[1:]!=ee[:-1]];out[ee[first]]=order[first]
    return out

def candidate_diagnostics(uf,role,D,scores_by):
    t=D['t'];n=len(t);x=D['X'];ep=D['ep'];y=D['y'].astype(bool);pos={k:i for i,k in enumerate(D['names'])}
    known=t.known.to_numpy(bool);count=np.bincount(ep,minlength=n)
    have_true=np.bincount(ep[y],minlength=n)>0
    # Pool/sex/gap are necessary conditions for the original hard gate.
    cap=(t.ncand.to_numpy()<=64)&(t.cep_n.to_numpy()<=64)&(t.union_n.to_numpy()<=64)
    gap=x[:,pos['gap_months']];sex=x[:,pos['sex_match']]==1
    true_band={}
    for band,(lo,hi) in b.BANDS.items():
        eligible=y&sex&cap[ep]&(gap>=lo)&(gap<=hi)
        true_band[band]=np.bincount(ep[eligible],minlength=n)>0
    true_hard=np.logical_or.reduce(list(true_band.values()))
    subsets=[('ALL',b.stable_rep(t))]+[(str(z),np.flatnonzero(t.scenario.eq(z))) for z in sorted(t.scenario.unique())]
    pooled=b.stable_rep(t);ps=t.pcdts.iloc[pooled].tolist()
    subsets += [('PCDT:'+pc,pooled[np.array([not z if pc=='SEM_PCDT' else pc in z for z in ps],bool)])
                for pc in sorted(set().union(*(set(z) for z in ps))|{'SEM_PCDT'})]
    out=[]
    for z,ii in subsets:
        if not len(ii):continue
        kn,na,ma=b.t.reasons(t.iloc[ii]);k=int(kn.sum())
        r=dict(uf=uf,role=role,estrato=z,groups=len(ii),known=k,natural=int(na.sum()),masked=int(ma.sum()),
               with_candidate=int((count[ii]>0).sum()),known_with_true=int((known[ii]&have_true[ii]).sum()),
               known_missed_candidate=int((known[ii]&~have_true[ii]).sum()),
               known_with_true_hard=int((known[ii]&true_hard[ii]).sum()))
        for band in b.BANDS:r['true_hard_'+band]=int((known[ii]&true_band[band][ii]).sum())
        out.append(r)
    ranks=[]
    for model,scores in scores_by.items():
        top=b.top_table(D,scores)
        for z,ii in subsets:
            if not len(ii):continue
            kn,na,ma=b.t.reasons(t.iloc[ii])
            for band in ('ANY',*b.BANDS):
                m=top['hard'][ii] if band=='ANY' else b.band_mask(top,band)[ii]
                good=top['good'][ii]
                ranks.append(dict(uf=uf,role=role,estrato=z,model=model,band=band,groups=len(ii),known=int(kn.sum()),
                    natural=int(na.sum()),masked=int(ma.sum()),hard_top=int(m.sum()),
                    correct=int((m&good&kn).sum()),wrong_known=int((m&kn&~good).sum()),
                    wrong_natural=int((m&na).sum()),wrong_masked=int((m&ma).sum())))
        del top
    return out,ranks

def required_unknown(prior,recall,ppv=.99,alpha=.0125):
    # Optimistic: zero wrong-known, fixed recall, zero false unknown.
    # Simultaneous bounds or imperfect recall only increase required n.
    fpr=prior*recall*(1/ppv-1)/(1-prior)
    return fpr,math.ceil(math.log(alpha)/math.log1p(-fpr))

def pipeta(a):
    need(os.uname().nodename.split('.')[0]=='pipeta','pipeta required')
    conf=read(OLD/'manifest.json');bundle,freeze=d5.bundle_verify(d5.BUNDLE)
    need(read(OLD/'private/bundle_index/freeze.json')==freeze,'V5B relocated freeze changed')
    need(conf['bundle_sha256']==sha(d5.BUNDLE/'bundle.json') and conf['v5b_code']==PIN_B and conf['code']==PIN_D,'worker provenance')
    a.dev_bundle_verified=True;a.fit_groups=conf['fit'];a.gate_groups=conf['gate'];a.cal_groups=conf['cal'];a.trees=conf['trees']
    a.msha=bind(a.output/'manifest.json',dict(code=sha(__file__),v5b=sha(OLD/'manifest.json'),bundle=conf['bundle_sha256'],scope='EXPOSED_DEV_ONLY',threads=a.ml_threads))
    v.save_tsv(a.output/'amostra_desconhecidos.tsv',[dict(prior=pi,recall=r,max_fpr=f,unknown_zero_error_min=n,
           alpha_one_sided=.0125,assumption='optimistic_zero_wrong_known_fixed_recall') for pi in (.01,.02,.05,.10,.20) for r in (.1,.2,.3,.5)
           for f,n in [required_unknown(pi,r)]])
    done=[]
    for uf in ('GO','SP'):
        b.guard(a);update(a,'V5C_RUNNING',phase='DEV_DIAGNOSTIC',uf=uf,ufs_done=done)
        folder=OLD/'private/long'/uf
        fp=dict(manifest=sha(OLD/'manifest.json'),uf=uf,freeze=sha(OLD/'private/bundle_index/freeze.json'),
                fit=a.fit_groups,gate=a.gate_groups,cal=a.cal_groups,trees=a.trees)
        need(read(folder/'manifest.json')==fp,'V5B model manifest')
        out=b.safe_dir(a.output/'private'/uf);mark=out/'done.json'
        expected=dict(manifest=a.msha,rank_markers=[stat(x) for x in sorted(folder.glob('*_rank.json'))])
        if mark.exists():
            need(v.done(mark,expected),'DEV checkpoint');done.append(uf);continue
        G=b.dev_load(a,uf,freeze,'GATE');A0=b.dev_load(a,uf,freeze,'CAL')
        need(G['names']==A0['names'] and set(G['t'].truth).isdisjoint(A0['t'].truth),'GATE/CAL overlap')
        tr=b.load_file(folder/'transform.joblib',fp);need(tr is not None,'transform checkpoint')
        sg={};sa={}
        # No expensive refit: use every available completed ranker.
        for exp in ('HGB_RAW','RF_RAW','ET_RAW','HGB_LAT32','RF_LAT32','ET_LAT32','HGB_PC_ABLATION'):
            b.guard(a);path=folder/(exp+'_rank.joblib')
            obj=b.load_file(path,fp)
            if obj is None:continue
            if hasattr(obj,'n_jobs'):obj.n_jobs=a.ml_threads
            repr0=exp.split('_',1)[1];log('RANK_REUSE',uf,exp)
            for D,dst in ((G,sg),(A0,sa)):
                X=b.rep(D['X'],repr0,tr,D['raw_n'])
                with threadpool_limits(limits=a.ml_threads):dst[exp]=obj.predict_proba(X)[:,1].astype(np.float32)
                del X
            del obj;gc.collect()
        raw=('HGB_RAW','RF_RAW','ET_RAW');need(all(x in sg for x in raw),'missing raw rankers')
        for zz in (sg,sa):
            zz['ENS_RAW']=np.mean([zz[x] for x in raw],axis=0)
            lat=[x for x in ('HGB_LAT32','RF_LAT32','ET_LAT32') if x in zz]
            if len(lat)>=2:zz['ENS_AVAILABLE_LAT']=np.mean([zz[x] for x in lat],axis=0)
        c0,r0=candidate_diagnostics(uf,'GATE',G,sg);c1,r1=candidate_diagnostics(uf,'CAL',A0,sa)
        v.save_tsv(a.output/f'{uf}_gargalos.tsv',c0+c1)
        v.save_tsv(a.output/f'{uf}_ranking.tsv',r0+r1)
        metrics=[];pc=[];selectors=[]
        for variant in ('RAW_AGREE3','RAW_AGREE3_CLIN_DUAL','RAW_AGREE2','AVAILABLE_ALL_AGREE'):
            b.guard(a);log('CONSENSUS_START',uf,variant)
            tt=[];pp=[]
            for D,scores in ((G,sg),(A0,sa)):
                ms=list(raw) if variant!='AVAILABLE_ALL_AGREE' else [z for z in scores if not z.startswith('ENS')]
                es=np.mean([scores[x] for x in ms],axis=0);top=b.top_table(D,es);lead=leaders(D,es)
                votes=sum((leaders(D,scores[x])==lead)&(lead>=0) for x in ms)
                th=2 if variant=='RAW_AGREE2' else len(ms)
                top['hard']&=votes>=th
                if variant=='RAW_AGREE3_CLIN_DUAL':top['hard']&=top['clinical']&top['dual']
                # Minimum confidence across ranks for the ensemble leader, not
                # a separately fitted gate. No calibration on CAL.
                p0=np.zeros(len(lead),float);ii=np.flatnonzero(lead>=0)
                p0[ii]=np.min([scores[x][lead[ii]] for x in ms],axis=0)
                tt.append(top);pp.append(p0)
            top,atop=tt;gp,ap=pp
            policies={tier:{band:b.select_policy(G,top,gp,band,b.stable_rep(G['t']),tier) for band in b.BANDS}
                      for tier in ('GOLD','SCREEN','PRATA99','PRATA98')}
            r,_=b.evaluation(uf,variant,'GATE_DEV',G,top,gp,policies)
            s,p0=b.evaluation(uf,variant,'CAL_DEV',A0,atop,ap,policies)
            metrics.extend(r+s);pc.extend(p0)
            for tier,ps in policies.items():
                for band,p0 in ps.items():selectors.append(dict(uf=uf,variant=variant,tier=tier,band=band,selected=p0 is not None,
                     rule=p0['rule'] if p0 else '',score=p0['score'] if p0 else '',margin=p0['margin'] if p0 else '',gate=p0['gate'] if p0 else ''))
            v.save_tsv(a.output/f'{uf}_metricas.tsv',metrics);v.save_tsv(a.output/f'{uf}_pcdt.tsv',pc)
            v.save_tsv(a.output/f'{uf}_seletores.tsv',selectors)
            log('CONSENSUS_DONE',uf,variant);del tt,pp,top,atop;gc.collect()
        files=[a.output/f'{uf}_{x}.tsv' for x in ('gargalos','ranking','metricas','pcdt','seletores')]
        v.checkpoint(mark,expected,files)
        done.append(uf);update(a,'V5C_RUNNING',ufs_done=done)
        del G,A0,sg,sa,tr;gc.collect()
    v.verify(freeze['block_stats'])
    update(a,'V5C_DEV_COMPLETE',phase='COMPLETE',ufs_done=done,validation='GATE threshold selection; CAL exposed development only; no new fitting')

def pack(a):
    # Only explicitly named aggregate files; no IDs, raw logs or model caches.
    import io
    names=['status.json','SP_reuso.tsv','SP_replay.tsv','SP_indice_test.tsv','SP_prediction_totals.tsv',
           'SP_competencias.tsv','SP_pcdt_resumo.tsv','SP_experimental_pcdt.tsv','SP_trajetorias.json','amostra_desconhecidos.tsv']
    for uf in ('GO','SP'):names.extend(f'{uf}_{s}.tsv' for s in ('gargalos','ranking','metricas','pcdt','seletores','validacao_v4u','validacao_v4u_pcdt'))
    # Prioritize status, sample size, diagnostics and pooled results over
    # large PCDT detail tables; all full TSVs remain on the server.
    p=a.archive;tmp=p.with_suffix('.tmp');used=0;omitted=[]
    with tarfile.open(tmp,'w:gz') as tf:
        for name in names:
            f=a.output/name
            if not f.is_file() or f.is_symlink():continue
            size=f.stat().st_size
            if used+size>9_000_000:
                omitted.append(dict(file=name,bytes=size,sha256=sha(f)))
                if name.endswith('_metricas.tsv'):
                    df=pd.read_csv(f,sep='\t');df=df[df.scenario.eq('ALL')]
                    data=df.to_csv(sep='\t',index=False).encode()
                    if used+len(data)<9_000_000:
                        ti=tarfile.TarInfo(f.stem+'_pooled.tsv');ti.size=len(data);ti.mode=0o600
                        tf.addfile(ti,io.BytesIO(data));used+=len(data)
                continue
            tf.add(f,arcname=name,recursive=False);used+=size
        data=json.dumps(dict(aggregate_only=True,omitted=omitted,bytes_before_compression=used),indent=2).encode()
        ti=tarfile.TarInfo('export_manifest.json');ti.size=len(data);ti.mode=0o600;tf.addfile(ti,io.BytesIO(data))
    os.replace(tmp,p);os.chmod(p,0o600);log('EXPORTED',p,p.stat().st_size)

def selftest():
    b.selftest()
    with tempfile.TemporaryDirectory() as td:
        import duckdb
        root=Path(td);db=duckdb.connect()
        try:
            base=root/'base.parquet';dest=root/'dest.parquet'
            v.copy(db,base,"""SELECT * FROM (VALUES
               ('SP','202601','r1','a','P',true,true,false,'U','U_1'),
               ('SP','202601','r2','b','P',true,true,false,'S','S_2'),
               ('SP','202601','r3','c','Q',false,false,true,'ORIGINAL','R_3'),
               ('SP','202601','r4','d','Q',true,false,false,'C','R_4')) t(uf,competencia,row_id,eid,pcdt,ausente,pa_ok,ref_ok,classe_base,pid_base)""")
            ref='a'*64
            db.execute(f"""CREATE TABLE monthly AS SELECT * FROM (VALUES
                ('a',{v.mi('202601')},false,'{ref}',NULL::VARCHAR,NULL::VARCHAR,.99,.5,NULL::DOUBLE,NULL::DOUBLE),
                ('b',{v.mi('202601')},false,NULL::VARCHAR,'{ref}','{ref}',NULL::DOUBLE,NULL::DOUBLE,.8,.7))
                t(eid,month_id,conflict,m_ref,screen_ref,prata_ref,m_score,m_margin,screen_score,prata_score)""").fetchall()
            v.copy(db,dest,annotation_sql(base,'monthly',v.mi('202601')))
            need(count_assert(db,base,dest)==4,'selftest reconciliation')
            need(db.execute("SELECT count(*) FROM (SELECT 100 m0,102 m1) f CROSS JOIN LATERAL range(CAST(f.m0 AS BIGINT),CAST(f.m1 AS BIGINT)+1) r(month_id)").fetchone()[0]==3,'month expansion')
            need(db.execute(f"SELECT classe_experimental,pid_experimental FROM {pq([dest])} WHERE eid='b'").fetchone()==('S','S_2'),'screen/prata must not promote')
            need(db.execute(f"SELECT count(*) FROM {pq([dest])} WHERE classe_experimental='M'").fetchone()[0]==1,'M row')
            need(sum(x['registros'] for x in monthly_qc(db,dest))==4,'QC')
            need(required_unknown(.05,.2)[1]>40000,'sample math')
            need(np.array_equal(leaders(dict(t=[0,1,2],ep=np.array([0,0,2])),np.array([.1,.9,.8])),[1,-1,2]),'leader alignment')
        finally:db.close()
    log('SELFTEST_OK V5C: native row reconciliation, class preservation, consensus alignment, sample bound')

def main():
    os.umask(0o077)
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('mode',choices=('bureta','pipeta','pack-bureta','pack-pipeta','self-test'))
    ap.add_argument('--budget-min',type=int,default=540)
    ap.add_argument('--ml-threads',type=int,default=4)
    ap.add_argument('--memory',default='20GB')
    ap.add_argument('--archive',type=Path)
    a=ap.parse_args()
    need(sha(b.__file__)==PIN_B and sha(d5.__file__)==PIN_D,'V5B dependency pins')
    if a.mode=='self-test':selftest();return
    host='bureta' if a.mode.endswith('bureta') else 'pipeta'
    a.output=C if host=='bureta' else P
    a.archive=a.archive or Path.home()/f'pid_v5c_{host}_resultados_20261228.tar.gz'
    b.safe_dir(a.output)
    if a.mode.startswith('pack-'):pack(a);return
    need(30<=a.budget_min<=900 and 1<=a.ml_threads<=10 and a.memory in ('12GB','16GB','18GB','20GB'),'resource caps')
    a.cache=b.safe_dir(Path('/var/tmp')/f'erlen_v5b_{os.getuid()}' if host=='bureta' else a.output/'cache')
    a.index_threads=3;a.index_shards=32;a.max_cache_gib=180;a.min_free_gib=5;a.max_rss_gib=25
    if host=='bureta':
        need(a.cache.stat().st_dev!=a.output.stat().st_dev,'NVMe cache must use separate filesystem')
    else:
        a.max_rss_gib=18;a.min_free_gib=8
    a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={}
    with contextlib.ExitStack() as st:
        for p,w in [(a.output,True)]+([(A,False),(B,False)] if host=='bureta' else [(OLD,False),(d5.BUNDLE,False)]):
            d5.lock(st,p,w)
        update(a,'V5C_RUNNING',phase='PREFLIGHT',scope='EXPERIMENTAL_NO_PRODUCTION')
        try:
            (bureta if host=='bureta' else pipeta)(a)
        except (b.Budget,b.t.BudgetStop) as e:
            update(a,'V5C_BUDGET_STOP',reason=str(e));log('BUDGET_STOP',str(e))
        except BaseException as e:
            update(a,'V5C_FAILED',error_type=type(e).__name__);traceback.print_exc();raise
        finally:pack(a)
    final=read(a.output/'status.json')['status'];log('V5C_END',final)
    if final=='V5C_BUDGET_STOP':raise SystemExit(2)

if __name__=='__main__':main()
