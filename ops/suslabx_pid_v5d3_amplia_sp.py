#!/usr/bin/env python3
"""V5D.3 SP: genuinely expand distinct labelled DEV people, precompute V3/CEP
candidate features and native SHAMAM profiles. No TEST labels, no persistence.
Historical source and prior holdout IDs used only for eligibility/exclusion.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,contextlib,json,shutil,tarfile,time
from pathlib import Path
import pandas as pd
import suslabx_pid_v5d1_retomada as h
d=h.d;b=h.b;v=h.v;d4=b.d;d5=d.d5;vb=d4.b
need=h.need;sha=h.sha;read=h.read;atomic=h.atomic;log=h.log;pq=h.pq;q=h.q
PIN_H='bd4177750c47869a0f0a493ef226bfafa980ce6a95d407c8caa4d014517d950f'
OUT=Path('/var/tmp/erlen_v5d3_sp_ferre')
ROLES=('GATE','CAL')
LABELS=('KNOWN','NATURAL','MASKED')
def update(a,state,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=state,uf='SP',elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        budget_minutes=a.budget_min,scope='NEW_DEV_PRECOMPUTATION_ONLY',production_assignments=0,
        independent_test_required=True,test_consumed=False,**a.progress))
def guard(a):h.guard(a)
def eligible_sql():
    return """WITH e0 AS (
      SELECT e.eid,e.ref,CASE WHEN hash('v3_dev_person:'||e.ref)%100 BETWEEN 50 AND 69 THEN 'GATE' ELSE 'CAL' END role,
         CASE WHEN a.id IS NULL THEN 'NATURAL' WHEN hash('v3_open:'||e.ref)%5=0 THEN 'MASKED' ELSE 'KNOWN' END reason
      FROM target e JOIN audit g USING(ref) LEFT JOIN anchor a ON e.ref=a.id
      WHERE g.ok AND e.ref IS NOT NULL AND regexp_full_match(e.ref,'[0-9a-f]{64}')
        AND hash('v3_dev_person:'||e.ref)%100>=50 AND hash('v4g_person_20261222:'||e.ref)%100<90
        AND NOT EXISTS(SELECT 1 FROM excluded x WHERE x.ref=e.ref)
        AND NOT EXISTS(SELECT 1 FROM seen x WHERE x.ref=e.ref)
      QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v5d3_episode:'||e.eid),e.eid)=1
    ) SELECT * FROM e0"""
def sample_sql(a):
    quota=f"CASE WHEN reason='KNOWN' THEN {a.known_per_block} WHEN reason='NATURAL' THEN {a.natural_per_block} ELSE {a.masked_per_block} END"
    return f"""WITH x AS (SELECT *,row_number() OVER(PARTITION BY role,reason ORDER BY hash('v5d3_group:'||ref),ref) rn,
      {quota} quota FROM eligible)
      SELECT eid,ref,role,reason,CAST(floor((rn-1)::DOUBLE/quota) AS INTEGER) block
      FROM x WHERE rn<=quota*{a.blocks_per_role} ORDER BY role,block,reason,ref"""
def counts(db,source):
    return v.rows(db,f'SELECT role,reason,count(*) people FROM {source} GROUP BY 1,2 ORDER BY 1,2')
def validate_samples(db,path):
    n,nd,ne,bad=db.execute(f"""SELECT count(*),count(DISTINCT ref),count(DISTINCT eid),
      count(*) FILTER(WHERE role NOT IN ('GATE','CAL') OR reason NOT IN ('KNOWN','MASKED','NATURAL')
         OR hash('v4g_person_20261222:'||ref)%100>=90
         OR (role='GATE') IS DISTINCT FROM (hash('v3_dev_person:'||ref)%100 BETWEEN 50 AND 69)
         OR NOT regexp_full_match(ref,'[0-9a-f]{{64}}') OR NOT regexp_full_match(eid,'[0-9a-f]{{64}}'))
      FROM {pq([path])}""").fetchall()[0]
    need(n==nd==ne and n>0 and bad==0,'sample grain/roles')
    return n
def prep_samples(a,db,fp,p,anchor):
    priv=a.private;chosen=priv/'samples.parquet';exclude=priv/'excluded_refs.parquet';mark=priv/'sample_done.json'
    if v.done(mark,fp):
        n=validate_samples(db,chosen);log('SAMPLE_REUSE',n);return chosen,exclude
    held=a.v3/'private/reserve/heldout.parquet'
    ap=d.period_paths(p['anchor'],'SP');aud=d.period_audit(p['anchor'])
    tp=d.period_paths(p['target'],'SP');ta=d.period_audit(p['target'])
    # Exclude all old V3 DEV target people, plus earlier V1/V2 target IDs
    # inventoried by V3. The latter and the holdout are used strictly as sets.
    old=[a.v3/'private'/f'sample_{z}_{uf}'/'targets.parquet' for z in ('FIT_A','FIT_B','FIT_C','GATE','CAL') for uf in ('GO','SP')]
    old.append(a.v3/'private/reserve/seen.parquet')
    for f in old+[held]+ap+aud+tp+ta:vb.checked(a.v3 if f.is_relative_to(a.v3) else a.v2,f)
    guard(a);update(a,'V5D3_RUNNING',stage='EXCLUDE_AND_CENSUS')
    # Exact same reference universe as V5D anchors, excluding reserved
    # bucket from the V3 generator BEFORE blocking/truncation.
    v.copy(db,exclude,f"""SELECT ref FROM {pq([held])} UNION SELECT DISTINCT e.ref
          FROM {pq(ap)} e JOIN {pq(aud)} g USING(ref)
          WHERE g.ok AND e.ref IS NOT NULL AND hash('v4g_person_20261222:'||e.ref)%100>=90""")
    for name,files in [('target',tp),('audit',ta),('anchor',[anchor]),('excluded',[exclude]),('seen',old)]:
        db.execute(f'CREATE TEMP VIEW {name} AS SELECT * FROM {pq(files)}').fetchall()
    db.execute('CREATE TEMP TABLE eligible AS '+eligible_sql()).fetchall()
    available=counts(db,'eligible')
    log('AVAILABLE',available)
    v.copy(db,chosen,sample_sql(a));n=validate_samples(db,chosen)
    need(db.execute(f'SELECT count(*) FROM {pq([chosen])} c JOIN excluded USING(ref)').fetchall()[0][0]==0,'excluded person in sample')
    need(db.execute(f'SELECT count(*) FROM {pq([chosen])} c JOIN seen USING(ref)').fetchall()[0][0]==0,'previous target in sample')
    selected=counts(db,pq([chosen]));m={(r['role'],r['reason']):r['people'] for r in selected}
    v.save_tsv(a.output/'amostragem.tsv',[dict(**x,selected=m.get((x['role'],x['reason']),0)) for x in available])
    v.checkpoint(mark,fp,[chosen,exclude,a.output/'amostragem.tsv'])
    log('SAMPLE_READY',n,selected)
    return chosen,exclude
def read_plan(a):
    a.v2=d.V2;a.v3=d.V3;a.v4b=d.ROOT/'pid_v4b_dev_20261218'
    for r in (a.v2,a.v3):
        x=read(r/'reports/final.json');need(x['status']=='FINALIZADO' and x['aplicados']==0,'source not final')
    m=read(a.v4b/'manifest.json');need(m['v2']==sha(a.v2/'manifest.json') and m['v3']==sha(a.v3/'manifest.json')
             and m['code']==d4.PIN['b'],'V4B source mismatch')
    for mod,k in [(vb,'b'),(d4.c4,'c'),(d4.v3m,'v3'),(d4.v3m.v2,'v2')]:need(sha(mod.__file__)==d4.PIN[k],'pinned source dependency '+k)
    cfg=read(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    pls={r:d4.custom_plan(cfg['plans'],'SP',r+'_LONG')[0] for r in ROLES}
    need(len({p['anchor'] for p in pls.values()})==1 and len({p['target'] for p in pls.values()})==1,'expected common historical/target periods')
    for p in pls.values():need(p['split'] in d4.v3m.DEVELOP,'non-DEV plan')
    side=d4.c4.cached_months(a.v4b,'SP',list(pls.values()))
    native={}
    for mon in vb.months(pls['GATE']['target']):
        z=d.BUNDLE/'SP/months'/f'{mon}.parquet';mark=z.with_suffix('.json')
        need(z.is_file() and mark.is_file(),'missing native monthly checkpoint')
        j=read(mark);need(j['file']==v.stat(z) and j['fingerprint']['code']==h.PIN,'native month integrity')
        native[mon]=z
    return pls,side,native
def block_qc(a,db,folder,chosen,block,role,features,target,vp,profile):
    n=validate_samples(db,chosen)
    t0=pq([target]);s0=pq([chosen]);f0=pq([features]);p0=pq([profile])
    mismatch=db.execute(f"""SELECT count(*) FROM {s0} s FULL OUTER JOIN {t0} t ON s.eid=t.eid
        WHERE s.eid IS NULL OR t.eid IS NULL OR t.truth IS DISTINCT FROM s.ref
        OR t.unknown_reason IS DISTINCT FROM s.reason OR t.known IS DISTINCT FROM (s.reason='KNOWN')""").fetchall()[0][0]
    need(mismatch==0,'expanded source labels disagree')
    nf,nf_dist,bad=db.execute(f"""SELECT count(*),count(DISTINCT (f.eid,f.ref)),
      count(*) FILTER(WHERE f.y IS DISTINCT FROM CAST(t.known AND f.ref=t.truth AS INTEGER)
      OR hash('v4g_person_20261222:'||f.ref)%100>=90)
      FROM {f0} f JOIN {t0} t USING(eid)""").fetchall()[0]
    need(nf==nf_dist and bad==0,'pair labels/reserve')
    need(db.execute(f'SELECT count(*) FROM {f0}').fetchall()[0][0]==nf,'candidate alignment')
    need(db.execute(f'SELECT count(*) FROM {p0}').fetchall()[0][0]==n,'profile grain')
    rows=v.rows(db,f"""WITH f AS (SELECT eid,count(*) pairs, max(y) hit FROM {f0} GROUP BY eid)
      SELECT t.unknown_reason reason,count(*) people,count(*) FILTER(WHERE coalesce(f.pairs,0)>0) with_candidate,
      count(*) FILTER(WHERE f.hit=1) correct_in_shortlist,coalesce(sum(f.pairs),0)::BIGINT pairs,
      count(*) FILTER(WHERE t.union_n>64) truncated_pool
      FROM {t0} t LEFT JOIN f USING(eid) GROUP BY 1 ORDER BY 1""")
    rows=[dict(role=role,block=block,**r) for r in rows]
    v.save_tsv(folder/'coverage.tsv',rows)
    return rows
def worker(a):
    pls,side,native=read_plan(a);bundle=d.BUNDLE/'SP/LONG';d.verify_bundle(bundle,'SP','LONG')
    anchor=bundle/'anchors.parquet'
    old=[a.v3/'private'/f'sample_{z}_{u}'/'targets.parquet' for z in ('FIT_A','FIT_B','FIT_C','GATE','CAL') for u in ('GO','SP')]
    old.extend([a.v3/'private/reserve/seen.parquet',a.v3/'private/reserve/heldout.parquet'])
    p=pls['GATE'];source=d.period_paths(p['anchor'],'SP')+d.period_audit(p['anchor'])+d.period_paths(p['target'],'SP')+d.period_audit(p['target'])
    fp=dict(code=sha(__file__),plan=pls,parent_bundle=sha(bundle/'bundle.json'),params=a.params,
         sources=[v.stat(x) for x in old+source+list(side.values())+list(native.values())],
         quotas=[a.blocks_per_role,a.known_per_block,a.natural_per_block,a.masked_per_block],
         packages=d5.versions())
    fp=json.loads(json.dumps(fp,sort_keys=True));d.bind(a.output/'manifest.json',fp)
    a.private=b.safe_dir(a.output/'private')
    db=b.con(a,memory=a.memory,threads=1)
    try:
        chosen,exclude=prep_samples(a,db,fp,pls['GATE'],anchor)
        plan=db.execute(f'SELECT role,block,count(*) n FROM {pq([chosen])} GROUP BY 1,2 ORDER BY block,role DESC').fetchall()
    finally:db.close()
    # Use the original V4D candidate/CEP pipeline, but with NVMe spill and
    # a bounded memory connection, no modifications to original scripts.
    vb.connect=lambda _a,_spill: b.con(a,memory=a.memory,threads=1)
    done=[];allrows=[]
    for role,block,n in plan:
        guard(a);folder=b.safe_dir(a.private/f'{role}_{block:03d}')
        sm=folder/'sample.parquet';sample=folder/'sample_v3.parquet';ck=folder/'sample.json'
        fpp=dict(parent=sha(a.output/'manifest.json'),role=role,block=block,n=n)
        if not v.done(ck,fpp):
            db=b.con(a,memory=a.memory,threads=1)
            try:
                v.copy(db,sm,f'SELECT * FROM {pq([chosen])} WHERE role={q(role)} AND block={int(block)}')
                need(validate_samples(db,sm)==n,'block size')
                v.copy(db,sample,f'SELECT eid,ref FROM {pq([sm])}')
                v.checkpoint(ck,fpp,[sm,sample])
            finally:db.close()
        cm=folder/'complete.json'
        if v.done(cm,fpp):
            rows=read(folder/'qc.json');log('BLOCK_REUSE',role,block,n)
        else:
            update(a,'V5D3_RUNNING',stage='V3_CANDIDATES',active_role=role,active_block=block,
                   completed=len(done),planned=len(plan),planned_people=sum(x[2] for x in plan),people_done=sum(x[2] for x in done))
            log('BLOCK_START',role,block,n)
            p=pls[role];vdir=folder/'v3';d4.pair_v3(a,p,sample,exclude,vdir,True)
            guard(a);update(a,'V5D3_RUNNING',stage='CEP_FEATURES')
            features,target,cols=d4.augment(a,p,sample,exclude,vdir,side,folder/'cep',n,True)
            guard(a);update(a,'V5D3_RUNNING',stage='NATIVE_PROFILE')
            profile=folder/'profile.parquet';mk=folder/'profile.json'
            if not v.done(mk,fpp):
                db=b.con(a,memory=a.memory,threads=1)
                try:
                    sql=f"""SELECT e.eid id,e.* FROM {pq(d.period_paths(p['target'],'SP'))} e JOIN {pq([sample])} s ON e.eid=s.eid AND e.ref=s.ref"""
                    need(d.make_profiles(a,db,folder,sql,list(native.values()),profile)==n,'native profile mismatch')
                    v.copy(db,folder/'mask.parquet',f"""SELECT s.ref id FROM {pq([sm])} s WHERE s.reason='MASKED' ORDER BY id""")
                    v.checkpoint(mk,fpp,[profile,folder/'mask.parquet'])
                finally:db.close()
            db=b.con(a,memory=a.memory,threads=1)
            try:rows=block_qc(a,db,folder,sm,block,role,features,target,vdir/'pairs.parquet',profile)
            finally:db.close()
            atomic(folder/'qc.json',rows)
            atomic(folder/'features.json',dict(features=cols,role=role,block=block))
            v.checkpoint(cm,fpp,[sm,sample,vdir/'pairs.parquet',vdir/'targets.parquet',features,target,profile,folder/'mask.parquet',folder/'qc.json',folder/'features.json'])
            log('BLOCK_DONE',role,block,n,rows)
        done.append((role,block,n));allrows.extend(rows);v.save_tsv(a.output/'candidatos.tsv',allrows)
        update(a,'V5D3_RUNNING',stage='CHECKPOINT',completed=len(done),planned=len(plan),people_done=sum(x[2] for x in done),planned_people=sum(x[2] for x in plan))
    v.verify(fp['sources'])
    update(a,'V5D3_COMPLETE',stage='COMPLETE',completed=len(done),planned=len(plan),
      people_done=sum(x[2] for x in done),planned_people=sum(x[2] for x in plan),
      note='New DEV people outside excluded prior samples; masks vary by block; per-person labels verified. No trained selector or production approval.')
def pack(a):
    files=[a.output/n for n in ('status.json','amostragem.tsv','candidatos.tsv','resources.json') if (a.output/n).is_file()]
    need(files,'no result')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p in files:tar.add(p,arcname=p.name,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive)
def selftest(a):
    # Run DuckDB on synthetic identities before touching real input.
    a.fixture=True
    db=b.con(a,memory='2GB',threads=1)
    try:
        db.execute("CREATE TABLE target AS SELECT sha256('e'||i||'-'||j) eid,sha256('p'||i) ref FROM range(1000) t(i),range(2) s(j)").fetchall()
        db.execute("CREATE TABLE audit AS SELECT DISTINCT ref,true ok FROM target").fetchall()
        db.execute("CREATE TABLE anchor AS SELECT ref id FROM audit WHERE hash(ref)%2=0").fetchall()
        db.execute("CREATE TABLE excluded AS SELECT ref FROM audit ORDER BY ref LIMIT 10").fetchall()
        db.execute("CREATE TABLE seen AS SELECT ref FROM audit ORDER BY ref DESC LIMIT 10").fetchall()
        db.execute('CREATE TABLE eligible AS '+eligible_sql()).fetchall()
        n,nd,ne=db.execute('SELECT count(*),count(DISTINCT ref),count(DISTINCT eid) FROM eligible').fetchall()[0]
        need(n==nd==ne and n>100,'one episode/person')
        need(db.execute('SELECT count(*) FROM eligible JOIN excluded USING(ref)').fetchall()[0][0]==0,'exclude')
        need(db.execute('SELECT count(*) FROM eligible JOIN seen USING(ref)').fetchall()[0][0]==0,'seen')
        db.execute('CREATE TABLE selected AS '+sample_sql(a)).fetchall()
        need(db.execute(f'SELECT count(*) FROM selected WHERE block<0 OR block>={a.blocks_per_role}').fetchall()[0][0]==0,'block limits')
        need(db.execute('SELECT count(*) FROM selected WHERE reason=\'NATURAL\' AND ref IN (SELECT id FROM anchor)').fetchall()[0][0]==0,'natural label')
        need(db.execute('SELECT count(*) FROM selected WHERE reason=\'MASKED\' AND (ref NOT IN (SELECT id FROM anchor) OR hash(\'v3_open:\'||ref)%5<>0)').fetchall()[0][0]==0,'mask label')
        log('SELFTEST_OK V5D3 distinct people, role, exclusions, reason and quotas')
    finally:db.close()
def main():
    os.umask(0o077)
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('worker','self-test','pack'))
    p.add_argument('--output',type=Path,default=OUT);p.add_argument('--archive',type=Path)
    p.add_argument('--memory',default='20GB');p.add_argument('--budget-min',type=int,default=360)
    p.add_argument('--blocks-per-role',type=int,default=5);p.add_argument('--known-per-block',type=int,default=4000)
    p.add_argument('--natural-per-block',type=int,default=10000);p.add_argument('--masked-per-block',type=int,default=10000)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={}
    a.max_rss_gib=25;a.min_free_gib=5;a.max_cache_gib=100;a.ml_threads=6
    need(1<=a.blocks_per_role<=10 and min(a.known_per_block,a.natural_per_block,a.masked_per_block)>0
          and a.known_per_block+a.natural_per_block+a.masked_per_block<=24000,'invalid quotas')
    a.output=b.safe_dir(a.output);a.cache=b.safe_dir(a.output/'cache')
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    need(sha(h.__file__)==PIN_H and sha(d.__file__)==h.PIN and sha(b.__file__)==d.PIN_B and sha(d5.__file__)==d.PIN_D,'pinned modules')
    if a.mode=='self-test':selftest(a);return
    need(os.uname().nodename.split('.')[0]=='bureta','bureta only')
    b.guard=h.guard
    with contextlib.ExitStack() as st:
        d5.lock(st,a.output,True)
        for x in (d.V2,d.V3,d.ROOT/'pid_v4b_dev_20261218',d.BUNDLE/'SP',d5.BUNDLE):d5.lock(st,x,False)
        atomic(a.output/'resources.json',h.resources());update(a,'V5D3_RUNNING',stage='PREFLIGHT')
        try:worker(a)
        except (b.Budget,KeyboardInterrupt) as e:update(a,'V5D3_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:update(a,'V5D3_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
