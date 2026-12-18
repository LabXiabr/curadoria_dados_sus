#!/usr/bin/env python3
"""V4B: development-only CEP augmentation of AM linkage. No PID writes.
Historical V2 monthly/episode Parquet + V3 development samples. Private sidecars
contain salted CEP tokens, not raw CEP. Never read V3 TEST/LATE target labels.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,csv,fcntl,hashlib,json,math,secrets
from collections import defaultdict
from pathlib import Path
import duckdb,numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

UFS=('GO','SP')
SPLITS=('FIT_A','FIT_B_GAP','CAL','CAL_GAP')
K=64
FIELDS=('meds','cids','muns','cneses','regimens','dose_patterns')
def q(x):return "'"+str(x).replace("'","''")+"'"
def pq(paths):return 'read_parquet(['+','.join(q(x) for x in paths)+'],hive_partitioning=false,union_by_name=true)'
def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def atomic(p,obj):
    t=p.with_suffix('.tmp');t.write_text(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n');os.replace(t,p)
def save_tsv(p,rows):
    if not rows:return
    t=p.with_suffix('.tmp')
    with t.open('w',newline='') as f:
        w=csv.DictWriter(f,list(rows[0]),delimiter='\t');w.writeheader();w.writerows(rows)
    os.replace(t,p)
def stat(p):
    s=Path(p).stat();return [str(p),s.st_size,s.st_mtime_ns]
def checked(run,p):
    m=read(p.parent/'done.json')
    if m['digest']!=read(run/'manifest.json')['digest'] or m['files'].get(p.name)!=p.stat().st_size:
        raise RuntimeError('bad source checkpoint '+str(p))
    return stat(p)
def verify(src):
    for p,n,t in src:
        if stat(p)!=[p,n,t]:raise RuntimeError('source changed '+p)
def connect(a,spill):
    spill.mkdir(parents=True,exist_ok=True,mode=0o700)
    c=duckdb.connect()
    for s in ("SET threads=1","SET preserve_insertion_order=false","SET memory_limit="+q(a.memory),"SET temp_directory="+q(spill)):
        c.execute(s).fetchall()
    return c
def mi(x):return int(x[:4])*12+int(x[4:])-1
def ym(x):return f'{x//12:04d}{x%12+1:02d}'
def months(period):
    _,lo,hi=period.split('_');return [ym(m) for m in range(mi(lo),mi(hi)+1)]
def episodes(v2,period,uf):return [v2/'private'/f'ep_{period}_{uf}_{i:02d}'/'episodios.parquet' for i in range(16)]
def audits(v2,period):return [v2/'private'/f'audit_{period}_{i:02d}'/'auditoria.parquet' for i in range(8)]
def sample(v3,plan):return v3/'private'/f"sample_{plan['sample']}_{plan['uf']}"/'targets.parquet'
def copy(c,path,query):
    tmp=path.with_suffix('.tmp.parquet')
    c.execute(f"COPY ({query}) TO {q(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)").fetchall()
    os.replace(tmp,path)
def cep_sql(uf,comp,raw,monthly,key):
    # Exact source file, exact authorization, exact competence. V2 monthly
    # grain can contain several PA competences: refuse those ambiguous cases.
    # Distinct valid CEPs must agree across ALL matching native AM rows.
    return f"""WITH a AS (SELECT trim(cast(ap_autoriz AS VARCHAR)) auth,
      trim(cast(ap_cmp AS VARCHAR)) cmp,trim(cast(ap_ceppcn AS VARCHAR)) cep FROM {pq(raw)}),
      b AS (SELECT auth, min(cep) FILTER(WHERE regexp_full_match(cep,'[0-9]{{8}}') AND cep<>'00000000') cep,
        count(DISTINCT cep) FILTER(WHERE regexp_full_match(cep,'[0-9]{{8}}') AND cep<>'00000000') ncep
        FROM a WHERE cmp={q(comp)} GROUP BY auth)
      SELECT sha256({q(uf+':')}||m.auth) eid,m.m,sha256({q(key)}||b.cep) cep
      FROM {pq([monthly])} m JOIN b USING(auth)
      WHERE m.m={mi(comp)} AND cm_first=m.m AND cm_last=m.m AND b.ncep=1"""
def build_month(a,v2,uf,comp,files,key,out):
    dst=out/f'{uf}_{comp}.parquet';done=out/f'{uf}_{comp}.json'
    month=v2/'private'/f'mes_{uf}_{comp}'/'mensal.parquet'
    src=[checked(v2,month)]+files
    verify(src)
    fingerprint={'sources':src,'key_sha256':hashlib.sha256(key.encode()).hexdigest(),'code_sha256':sha(__file__)}
    if done.exists():
        old=read(done)
        if old['fingerprint']!=fingerprint or not dst.is_file() or dst.stat().st_size!=old['size']:
            raise RuntimeError('sidecar checkpoint mismatch '+str(dst))
        return dst,old['result']
    c=connect(a,out/'spill')
    try:
        # Every physical AM member must carry CEP, auth and APAC competence.
        absent=False
        for f,_,_ in files:
            cols={r[0].lower() for r in c.execute('DESCRIBE SELECT * FROM '+pq([f])).fetchall()}
            if not {'ap_cmp','ap_autoriz'}<=cols:raise RuntimeError('historic AM key unavailable: '+f)
            absent|='ap_ceppcn' not in cols
        if absent:
            copy(c,dst,"SELECT NULL::VARCHAR eid,NULL::INTEGER m,NULL::VARCHAR cep WHERE false")
        else:
            copy(c,dst,cep_sql(uf,comp,[x[0] for x in files],month,key))
        total=c.execute('SELECT count(*) FROM '+pq([month])).fetchone()[0]
        n,nd=c.execute('SELECT count(*),count(DISTINCT eid) FROM '+pq([dst])).fetchone()
        if n!=nd or n>total:raise RuntimeError('CEP sidecar grain mismatch')
        verify(src)
        result={'uf':uf,'competencia':comp,'autor_mes_v2':total,'com_cep_exato':n,'status_cep':'CAMPO_AUSENTE' if absent else 'OK'}
        atomic(done,{'fingerprint':fingerprint,'size':dst.stat().st_size,'result':result})
        print('CEP',uf,comp,n,'/',total,flush=True)
        return dst,result
    finally:c.close()
def overlap(x,y):return f'list_count(list_intersect({x},{y}))'
def jacc(x,y):
    n=overlap(x,y);return f'coalesce({n}::DOUBLE/nullif(list_count({x})+list_count({y})-{n},0),0)'
def make_pairs(c,pairfile):
    # CEP route uses all historic matches for the selected target CEPs.
    # No frequency cut or dense Cartesian join without demographics.
    c.execute("""CREATE TEMP TABLE cep_index AS
      SELECT DISTINCT e.ref,e.eid,s.cep,e.m1,b.sx,b.blo,b.bhi
      FROM anc e JOIN ac s USING(eid) JOIN bounds b ON b.ref=e.ref
      WHERE s.cep IN (SELECT cep FROM tc)""")
    c.execute("""CREATE TEMP TABLE cep_best AS SELECT ref,cep,eid,m1,sx,blo,bhi FROM cep_index
      QUALIFY row_number() OVER(PARTITION BY ref,cep ORDER BY m1 DESC,eid)=1""")
    c.execute(f"""CREATE TEMP TABLE cep_all AS
       SELECT t.eid,i.ref,
         min(greatest(i.blo-t.bhi,t.blo-i.bhi,0)) bg,
         min(abs((i.blo+i.bhi)-(t.blo+t.bhi))/2.0) center_gap,
         max({jacc('h.meds','t.meds')}) med,
         max({jacc('h.cids','t.cids')}) cid,
         max({jacc('h.cneses','t.cneses')}) cnes,
         max({jacc('h.regimens','t.regimens')}) reg,
         min(t.m0-i.m1) lag,count(DISTINCT i.cep) shared_cep
       FROM tc x JOIN tar t USING(eid)
       JOIN cep_best i ON i.cep=x.cep AND i.sx=t.sx AND i.blo<=t.bhi+6 AND i.bhi>=t.blo-6
       JOIN anc h ON h.eid=i.eid
       GROUP BY 1,2""")
    c.execute("""CREATE TEMP TABLE cep_rank AS SELECT *,
      count(*) OVER(PARTITION BY eid) cep_n,
      row_number() OVER(PARTITION BY eid ORDER BY bg,reg DESC,med DESC,cid DESC,cnes DESC,center_gap,lag,ref) cep_rn
      FROM cep_all""")
    c.execute(f"""CREATE TEMP TABLE base AS SELECT p.eid,p.ref,p.pre_rank base_rn
       FROM {pq([pairfile])} p JOIN tar t USING(eid) WHERE p.pre_rank<={K}""")
    c.execute(f"""CREATE TEMP TABLE routes AS WITH cp AS
      (SELECT eid,ref,cep_rn FROM cep_rank WHERE cep_rn<={K})
      SELECT coalesce(b.eid,cp.eid) eid,coalesce(b.ref,cp.ref) ref,
      b.base_rn,cp.cep_rn FROM base b FULL JOIN cp USING(eid,ref)""")
    c.execute("""CREATE TEMP TABLE last_ep AS SELECT * FROM anc
      WHERE ref IN (SELECT ref FROM routes)
      QUALIFY row_number() OVER(PARTITION BY ref ORDER BY m1 DESC,eid)=1""")
    c.execute("""CREATE TEMP TABLE cep_counts AS SELECT eid,max(cep_n) cep_n FROM cep_rank GROUP BY eid""")
    c.execute("""CREATE TEMP TABLE union_counts AS SELECT eid,count(*) union_n FROM routes GROUP BY eid""")
    c.execute("""CREATE TEMP TABLE tc_count AS SELECT eid,count(*) cep_target_n FROM tc GROUP BY eid""")
    # Common feature definitions apply to both candidate routes. No reference,
    # auth, raw CEP, diagnosis or medication CODE enters the model directly.
    exprs={
       'base_rank':'coalesce(r.base_rn,129)','cep_rank':'coalesce(r.cep_rn,129)',
       'base_present':'(r.base_rn IS NOT NULL)::INTEGER','cep_present':'(r.cep_rn IS NOT NULL)::INTEGER',
       'cep_overlap_n':'coalesce(x.shared_cep,0)','cep_target_n':'coalesce(tc.cep_target_n,0)',
       'log_cep_pool':'ln(1+coalesce(cc.cep_n,0))','log_base_pool':'ln(1+t.ncand)',
       'birth_gap':'greatest(b.blo-t.bhi,t.blo-b.bhi,0)',
       'birth_center':'abs((b.blo+b.bhi)-(t.blo+t.bhi))/2.0',
       'sex_match':'(b.sx=t.sx)::INTEGER','gap_months':'t.m0-h.m1',
       'log_history':'ln(1+b.ne)','target_nm':'t.nm',
       'cep_med_j':'coalesce(x.med,0)','cep_cid_j':'coalesce(x.cid,0)',
       'cep_reg_j':'coalesce(x.reg,0)','cep_cnes_j':'coalesce(x.cnes,0)',
       'cep_lag':'coalesce(x.lag,-1)','peso_diff':'abs(h.peso-t.peso)',
       'altura_diff':'abs(h.altura-t.altura)',
       'qty_diff':'abs(ln(1+greatest(h.qty,0))-ln(1+greatest(t.qty,0)))'}
    exprs.update({f'last_{f}_j':jacc('h.'+f,'t.'+f) for f in FIELDS})
    features=list(exprs)
    c.execute(f"""CREATE TEMP TABLE features AS SELECT r.eid,r.ref,
       (r.ref=t.truth AND t.known)::INTEGER y,
       {','.join(f'coalesce(cast(({v}) AS DOUBLE),-1) AS {k}' for k,v in exprs.items())}
       FROM routes r JOIN tar t USING(eid) JOIN bounds b ON b.ref=r.ref
       JOIN last_ep h ON h.ref=r.ref LEFT JOIN cep_all x ON x.eid=r.eid AND x.ref=r.ref
       LEFT JOIN cep_counts cc ON cc.eid=r.eid LEFT JOIN tc_count tc ON tc.eid=r.eid""")
    if c.execute('SELECT (SELECT count(*) FROM routes)-(SELECT count(*) FROM features)').fetchone()[0]:
        raise RuntimeError('candidate feature grain mismatch')
    return features
def prepare(a,v2,v3,plan,sidecars,out,cap):
    uf,z=plan['uf'],plan['split']
    anc=episodes(v2,plan['anchor'],uf);aud=audits(v2,plan['anchor']);tar=episodes(v2,plan['target'],uf)
    held=v3/'private'/'reserve'/'heldout.parquet'
    base=v3/'private'/f'pairs_{z}_{uf}'/'targets.parquet';pairs=base.parent/'pairs.parquet';smp=sample(v3,plan)
    ap=[sidecars[m] for m in months(plan['anchor'])];tp=[sidecars[m] for m in months(plan['target'])]
    src=[checked(v2,p) for p in anc+aud+tar]+[checked(v3,p) for p in (held,base,pairs,smp)]+[stat(p) for p in ap+tp]
    out.mkdir(exist_ok=True,mode=0o700)
    f=out/'features.parquet';t=out/'targets.parquet';done=out/'done.json'
    fingerprint={'plan':plan,'sources':src,'cap':cap,'code_sha256':sha(__file__)}
    if done.exists():
        j=read(done)
        if j['fingerprint']!=fingerprint or any(stat(out/p)[1:]!=s for p,s in j['files'].items()):
            raise RuntimeError('pair checkpoint mismatch')
        return f,t,j['features']
    c=connect(a,out/'spill')
    try:
        c.execute('CREATE TEMP VIEW held AS SELECT ref FROM '+pq([held]))
        c.execute('CREATE TEMP VIEW sample AS SELECT DISTINCT ref FROM '+pq([smp]))
        if c.execute('SELECT count(*) FROM sample JOIN held USING(ref)').fetchone()[0]:
            raise RuntimeError('development/holdout overlap')
        c.execute(f"""CREATE TEMP TABLE anc AS SELECT e.eid,e.ref,e.blo,e.bhi,e.sx,e.m0,e.m1,e.peso,e.altura,e.qty,
           {','.join('e.'+x for x in FIELDS)} FROM {pq(anc)} e JOIN {pq(aud)} g USING(ref)
           WHERE g.ok AND NOT EXISTS (SELECT 1 FROM held h WHERE h.ref=e.ref)
           AND NOT (e.ref IN (SELECT ref FROM sample) AND hash('v3_open:'||e.ref)%5=0)""")
        c.execute("""CREATE TEMP TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,count(*) ne
           FROM anc GROUP BY ref""")
        c.execute(f"""CREATE TEMP TABLE choose AS SELECT * FROM {pq([base])}
          ORDER BY hash('v4a_probe:'||eid),eid LIMIT {cap}""")
        if c.execute("SELECT count(*) FROM choose t WHERE t.known IS DISTINCT FROM EXISTS(SELECT 1 FROM bounds b WHERE b.ref=t.truth)").fetchone()[0]:
            raise RuntimeError('anchor availability differs from V3')
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT e.eid,e.blo,e.bhi,e.sx,e.m0,e.m1,e.nm,e.peso,e.altura,e.qty,
           {','.join('e.'+x for x in FIELDS)},t.truth,t.known,t.ncand,t.n,t.unknown_reason
           FROM {pq(tar)} e JOIN choose t ON e.eid=t.eid AND e.ref=t.truth""")
        if c.execute('SELECT (SELECT count(*) FROM tar)-(SELECT count(*) FROM choose)').fetchone()[0]:
            raise RuntimeError('target grain mismatch')
        c.execute(f'CREATE TEMP VIEW ac AS SELECT eid,cep FROM {pq(ap)}')
        c.execute(f'CREATE TEMP TABLE tc AS SELECT DISTINCT s.eid,s.cep FROM {pq(tp)} s JOIN tar USING(eid)')
        features=make_pairs(c,pairs)
        copy(c,f,'SELECT * FROM features')
        copy(c,t,"""SELECT t.eid,t.truth,t.known,t.n,t.unknown_reason,t.ncand,t.cids,
          row_number() OVER (ORDER BY hash('v4a_probe:'||t.eid),t.eid) probe_rank,
          coalesce(c.cep_n,0) cep_n,coalesce(u.union_n,0) union_n,coalesce(v.cep_target_n,0) cep_target_n
          FROM tar t LEFT JOIN cep_counts c USING(eid) LEFT JOIN union_counts u USING(eid)
          LEFT JOIN tc_count v USING(eid)""")
        verify(src)
        atomic(done,{'fingerprint':fingerprint,'features':features,'files':{p.name:stat(p)[1:] for p in (f,t)}})
        print('PAIRS',uf,z,flush=True)
        return f,t,features
    finally:c.close()
def wilson(x,n):
    if not n:return 0.,1.
    z=1.959963984540054;p=x/n;d=1+z*z/n;mid=(p+z*z/(2*n))/d
    half=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d
    return max(0.,mid-half),min(1.,mid+half)
def metrics(d,mask):
    acc=d.loc[mask].copy();good=(acc.best_ref==acc.truth)&acc.known
    g=good.groupby(acc.truth).all()
    u=mask.loc[~d.known].groupby(d.loc[~d.known,'truth']).any()
    n=len(acc);ng=len(g);nu=len(u);correct=int(good.sum());known=int(d.known.sum())
    lo=wilson(int(g.sum()),ng)[0];hi=wilson(int(u.sum()),nu)[1]
    return {'episodes':len(d),'known':known,'accepted':n,'correct':correct,'precision':correct/n if n else None,
      'recall_known':correct/known if known else None,'accepted_groups':ng,'group_ci95_lower':lo,
      'unknown_groups':nu,'unknown_accepted_groups':int(u.sum()),'unknown_ci95_upper':hi,
      'gate_dev':bool(n and correct/n>=.99 and ng>=400 and nu>=400 and lo>=.99 and hi<=.01)}
def score(a,files,features,model):
    c=duckdb.connect()
    try:
        p=c.execute('SELECT * FROM '+pq([files[0]])).fetchdf()
        t=c.execute('SELECT * FROM '+pq([files[1]])).fetchdf()
    finally:c.close()
    p['score']=model.predict_proba(p[features].to_numpy(dtype=np.float32))[:,1] if len(p) else np.empty(0)
    p=p.sort_values(['eid','score','ref'],ascending=[True,False,True])
    p['rank']=p.groupby('eid').cumcount()+1
    best=p[p['rank']==1].set_index('eid')
    second=p[p['rank']==2].set_index('eid')
    t['best_ref']=t.eid.map(best.ref);t['score']=t.eid.map(best.score)
    t['margin']=t.score-t.eid.map(second.score).fillna(0)
    t.known=t.known.astype(bool)
    def retrieval(t,p):
        # Compare routes with equal budget; union before re-ranking is separate.
        known=t[t.known]
        hit=p[p.y==1]
        def count(col):return int(hit.loc[hit[col]<=K,'eid'].nunique())
        n=len(known)
        report={'target_episodes':len(t),'known':n,'with_cep':int((t.cep_target_n>0).sum()),
          'baseline_hits_k64':count('base_rank'),'cep_hits_k64':count('cep_rank'),
          'union_hits_up_to128':int(hit.eid.nunique()),'learned_union_hits_k64':count('rank'),
          'baseline_recall_k64':count('base_rank')/n if n else None,'cep_recall_k64':count('cep_rank')/n if n else None,
          'union_recall_up_to128':hit.eid.nunique()/n if n else None,'learned_union_recall_k64':count('rank')/n if n else None,
          'mean_cep_pool':float(t.cep_n.mean()),'cep_pool_gt64':int((t.cep_n>K).sum()),
          'union_gt64':int((t.union_n>K).sum()),'production_assignments':0}
        return report
    subset=t[t.probe_rank<=3000]
    return t,retrieval(t,p),retrieval(subset,p[p.eid.isin(subset.eid)])
def accept(d,s,m):
    # Retain prior no-truncation constraint for development gate; no automatic
    # acceptance where either route or their union could have dropped rivals.
    return d.best_ref.notna()&(d.ncand<=K)&(d.cep_n<=K)&(d.union_n<=K)&(d.score>=s)&(d.margin>=m)
def selftest():
    import tempfile
    with tempfile.TemporaryDirectory() as td:
        c=duckdb.connect();p=Path(td)
        copy(c,p/'raw.parquet',"""SELECT * FROM (VALUES ('1','202301','12345678'),('2','202301','12345678'),
          ('2','202301','87654321'),('3','202302','12345678'),('4','202301','12345678')) t(ap_autoriz,ap_cmp,ap_ceppcn)""")
        copy(c,p/'month.parquet',f"""SELECT auth,{mi('202301')} m,{mi('202301')} cm_first,
          {mi('202301')}+delta cm_last FROM (VALUES ('1',0),('2',0),('3',0),('4',1)) t(auth,delta)""")
        expect=c.execute(cep_sql('GO','202301',[p/'raw.parquet'],p/'month.parquet','fake:')).fetchall()
        assert expect==[(hashlib.sha256(b'GO:1').hexdigest(),mi('202301'),hashlib.sha256(b'fake:12345678').hexdigest())]
        # Synthetic candidates: one correct CEP match outside baseline, one
        # wrong-sex candidate excluded, one same-CEP wrong competitor.
        fixed="['0600000001'] meds,['M05'] cids,['123'] muns,['456'] cneses,['r'] regimens,['d'] dose_patterns"
        c.execute(f"""CREATE TEMP TABLE anc AS SELECT eid,ref,blo,bhi,sx,100 m0,101 m1,70.0 peso,170.0 altura,2.0 qty,{fixed}
          FROM (VALUES ('a','A',10,18,1),('b','B',10,18,1),('c','C',10,18,2)) t(eid,ref,blo,bhi,sx)""")
        c.execute("""CREATE TEMP TABLE bounds AS SELECT ref,blo,bhi,sx,1 ne FROM anc""")
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT 'x' eid,'A' truth,true known,1 ncand,10 blo,18 bhi,1 sx,113 m0,114 m1,2 nm,
          70.0 peso,170.0 altura,2.0 qty,{fixed}""")
        c.execute("CREATE TEMP TABLE ac AS SELECT eid,'zip' cep FROM anc")
        c.execute("CREATE TEMP TABLE tc AS SELECT 'x' eid,'zip' cep")
        copy(c,p/'base.parquet',"SELECT 'x' eid,'B' ref,1 pre_rank")
        features=make_pairs(c,p/'base.parquet')
        assert len(features)>20
        assert c.execute("SELECT ref,y FROM features ORDER BY ref").fetchall()==[('A',1),('B',0)]
        assert c.execute('SELECT max(cep_n) FROM cep_rank').fetchone()[0]==2
        c.close()
    assert wilson(400,400)[0]>=.99 and wilson(0,400)[1]<=.01
    assert wilson(399,400)[0]<.99
    print('SELFTEST_OK: exact AM/PA competence, conflicting CEP refusal, common candidate features, sex constraint, Wilson gate',flush=True)
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lake-root',default='/dados/abertos/suslabx');p.add_argument('--v2-run',default='med_traj_v2_go_sp_20261213');p.add_argument('--v3-run',default='med_traj_v3_go_sp_20261215')
    p.add_argument('--output',type=Path);p.add_argument('--uf',nargs='+',choices=UFS,default=list(UFS))
    p.add_argument('--fit-cap',type=int,default=6000);p.add_argument('--cal-cap',type=int,default=12000)
    p.add_argument('--memory',default='20GB');p.add_argument('--self-test',action='store_true')
    a=p.parse_args();os.umask(0o077)
    selftest()
    if a.self_test:return
    if not a.output or not 3000<=a.fit_cap<=12000 or not 3000<=a.cal_cap<=16000:p.error('bounded sample sizes and --output required')
    root=Path(a.lake_root)/'state'/'identity';v2=root/a.v2_run;v3=root/a.v3_run
    for run in (v2,v3):
        j=read(run/'reports'/'final.json')
        if j.get('status')!='FINALIZADO' or j.get('aplicados')!=0:raise RuntimeError('completed unapplied source required')
    cfg=read(v2/'manifest.json')['config'];cfg3=read(v3/'manifest.json')['config'];plans=cfg3['plans']
    if read(v2/'manifest.json')['digest'] not in cfg3['source_manifests']:raise RuntimeError('V3 does not pin this V2')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    with (a.output/'.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        mf=a.output/'manifest.json'
        fingerprint={'v2':sha(v2/'manifest.json'),'v3':sha(v3/'manifest.json'),'code':sha(__file__),'uf':a.uf,'fit_cap':a.fit_cap,'cal_cap':a.cal_cap,
          'duckdb':duckdb.__version__,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        if mf.exists() and read(mf)!=fingerprint:raise RuntimeError('configuration changed; new output required')
        atomic(mf,fingerprint)
        keyfile=a.output/'.cep_secret'
        if not keyfile.exists():
            if (a.output/'sidecar').exists():raise RuntimeError('missing private CEP key')
            keyfile.write_text(secrets.token_hex(32)+':')
        key=keyfile.read_text()
        side=a.output/'sidecar';side.mkdir(exist_ok=True,mode=0o700)
        entries=defaultdict(list)
        for sub,u,comp,rel,n,t in cfg['inputs']:
            if sub=='AM' and u in a.uf:entries[u,str(comp)].append([str(Path(cfg['root'])/rel),n,t])
        all_retrieval=[];grids=[];qcs=[];policies=[];monthly=[]
        for u in a.uf:
            plan=[plans[z+'_'+u] for z in SPLITS]
            need=sorted({m for x in plan for period in (x['anchor'],x['target']) for m in months(period)})
            sidecars={}
            for m in need:
                if not entries[u,m]:raise RuntimeError('missing AM in V2 manifest '+u+' '+m)
                sidecars[m],res=build_month(a,v2,u,m,entries[u,m],key,side);monthly.append(res)
            # FIT/CAL separation on opaque reference groups, not merely episodes.
            c=duckdb.connect()
            fitpaths=[sample(v3,x) for x in plan if x['split'].startswith('FIT')]
            calpaths=[sample(v3,x) for x in plan if x['split'].startswith('CAL')]
            if c.execute(f"SELECT count(*) FROM (SELECT DISTINCT ref FROM {pq(fitpaths)}) JOIN (SELECT DISTINCT ref FROM {pq(calpaths)}) USING(ref)").fetchone()[0]:
                raise RuntimeError('FIT/CAL group overlap')
            c.close()
            data={x['split']:prepare(a,v2,v3,x,sidecars,a.output/(u+'_'+x['split']),a.fit_cap if x['split'].startswith('FIT') else a.cal_cap) for x in plan}
            features=data['FIT_A'][2]
            if any(x[2]!=features for x in data.values()):raise RuntimeError('inconsistent feature schema')
            c=duckdb.connect()
            train=c.execute(f"""SELECT {','.join(features)},y FROM {pq([data[z][0] for z in SPLITS if z.startswith('FIT')])}""").fetchdf();c.close()
            y=train.y.to_numpy(dtype=np.int8);x=train[features].to_numpy(dtype=np.float32);del train
            if len(y)==0 or len(np.unique(y))!=2 or y.sum()<100:raise RuntimeError('insufficient FIT labels')
            w=np.where(y==1,1.,max(.05,min(1.,3*int(y.sum())/max(int((y==0).sum()),1))))
            model=HistGradientBoostingClassifier(max_iter=180,learning_rate=.06,max_leaf_nodes=31,min_samples_leaf=60,l2_regularization=2.,early_stopping=False,random_state=36218)
            model.fit(x,y,sample_weight=w);del x,y,w
            print('FIT COMPLETE',u,flush=True)
            cal={}
            for z in ('CAL','CAL_GAP'):
                cal[z],r,r3=score(a,data[z],features,model);all_retrieval.append({'uf':u,'split':z,'sample':'FULL_DEV',**r})
                all_retrieval.append({'uf':u,'split':z,'sample':'HASH_PREFIX_3000',**r3})
                print(json.dumps(all_retrieval[-1],allow_nan=False),flush=True)
            trial=[]
            for s in (.80,.90,.95,.97,.98,.99,.995,.997,.999,.9995,.9999):
                for m in (.02,.05,.10,.20,.30,.40):
                    rs={z:metrics(d,accept(d,s,m)) for z,d in cal.items()}
                    row={'uf':u,'score_min':s,'margin_min':m,'gate_both_dev':all(x['gate_dev'] for x in rs.values()),
                         **{z+'_'+k:v for z,x in rs.items() for k,v in x.items()}}
                    trial.append(row);grids.append(row)
            approved=[r for r in trial if r['gate_both_dev']]
            best=max(approved or trial,key=lambda r:(r['CAL_correct']+r['CAL_GAP_correct']) if approved else min(r['CAL_group_ci95_lower'],r['CAL_GAP_group_ci95_lower']))
            policies.append({**best,'production_authorized':False,'test_independent_required':True})
            # CID-specific diagnostics, NOT PCDT cohort definitions or release.
            # Report only group sizes >=50. Overlapping CIDs: not additive.
            for z,d in cal.items():
                mask=accept(d,best['score_min'],best['margin_min'])
                exploded=d[['eid','truth','cids']].explode('cids').dropna(subset=['cids']).drop_duplicates(['eid','cids'])
                for cid,g in exploded.groupby('cids'):
                    if g.truth.nunique()<50:continue
                    subd=d.loc[d.eid.isin(g.eid)]
                    qcs.append({'uf':u,'split':z,'cid':str(cid),'diagnostic_only':True,**metrics(subd,mask.loc[subd.index])})
        save_tsv(a.output/'mensal_cep.tsv',monthly);save_tsv(a.output/'retrieval.tsv',all_retrieval)
        save_tsv(a.output/'grid_dev.tsv',grids);save_tsv(a.output/'cq_cid_dev.tsv',qcs)
        atomic(a.output/'status.json',{'status':'DEV_ONLY_COMPLETE','production_assignments':0,'new_test_consumed':False,'policies':policies,'warning':'Exploratory development only. CID is not a validated PCDT cohort. Native AM only; no AQ/AR PID assignment.'})
        print(a.output/'status.json',flush=True)
if __name__=='__main__':main()
