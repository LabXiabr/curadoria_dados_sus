#!/usr/bin/env python3
"""ERLEN_PID V5B: cached historical indices, guarded frozen replay and
long-window DEV experiments. No prior checkpoints or production writes.

The historical index is only used on label-free V5A sentinel targets. It is
never reused for development masks. V4D DEV pairs remain exposed development,
not independent TEST. All patient-level files/models stay in private storage.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='1'
import argparse, ast, contextlib, csv, fcntl, gc, hashlib, inspect, json, re, shutil, sys, time, tarfile, traceback, tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np
import pandas as pd
import duckdb
import joblib
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier, ExtraTreesClassifier
from sklearn.decomposition import TruncatedSVD
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5a_integral as v
import suslabx_pid_v5a_sp_fast as fast
import suslabx_pid_v4d_suite as d
import suslabx_pid_v4t_especialistas as t
import suslabx_pid_v4o_pcdt as o

ROOT=v.ROOT
A5=ROOT/'pid_v5a_20261226'
D4=ROOT/'pid_v4d_20261220'
PINS={'v5a':'c7fe85ca9dcf1b93aeefdb59771491c414a178959dc5822b05769dc7b5b2695c',
      'fast':'cc2d65c33c39b6ea429e0b51d035b023e94c4ae38184a04119e2872c5327594a',
      'd':'1ec1080db828baf94b30891d15d5c550fd4f53ab40b48100fcd0697f15907215'}
BANDS={'RECENT':(0,6),'MEDIUM':(7,12),'LONG':(13,24),'XLONG':(25,36)}
EXPERIMENTS=('HGB_RAW','RF_RAW','ET_RAW','ENS_RAW','HGB_LAT32','RF_LAT32','ET_LAT32','ENS_LAT32','HGB_PC_ABLATION')
need=v.need; log=v.log; q=v.q; pq=v.pq; read=v.read; sha=v.sha; stat=v.stat; atomic=v.atomic
class Budget(Exception):pass

def guard(a):
    if time.monotonic()>=a.deadline:raise Budget('time')
    if v.available()<a.min_free_gib:raise Budget('RAM available')
    rss=int(next(x.split()[1] for x in Path('/proc/self/status').read_text().splitlines() if x.startswith('VmRSS:')))/1024**2
    if rss>a.max_rss_gib:raise Budget('RSS')
    if not getattr(a,'fixture',False):
        if shutil.disk_usage(a.cache).free<120*10**9:raise Budget('NVMe headroom')
        if sum(p.stat().st_size for p in a.cache.glob('*/historical.duckdb'))>a.max_cache_gib*1024**3:raise Budget('index disk cap')

def con(a,path=None,threads=1,memory=None):
    guard(a)
    db=duckdb.connect(str(path) if path else ':memory:')
    spill=a.cache/'spill';spill.mkdir(exist_ok=True,mode=0o700)
    for s in (f'SET threads={int(threads)}','SET preserve_insertion_order=false',
              'SET memory_limit='+q(memory or a.memory),'SET temp_directory='+q(spill),
              "SET max_temp_directory_size='120GB'"):
        db.execute(s).fetchall()
    return db

def safe_dir(p):
    p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(not p.is_symlink() and p.stat().st_uid==os.getuid() and p.stat().st_mode&0o077==0,'private path')
    return p

def checkpoint_file(path,obj,fp):
    tmp=path.with_suffix('.tmp')
    joblib.dump(obj,tmp,compress=1);os.replace(tmp,path)
    atomic(path.with_suffix('.json'),dict(fingerprint=fp,sha256=sha(path)))

def load_file(path,fp):
    marker=path.with_suffix('.json')
    if not marker.exists():return None
    r=read(marker);need(r['fingerprint']==fp and sha(path)==r['sha256'],'model checkpoint mismatch')
    return joblib.load(path)

def source_sql(fn,table):
    # Extract literal SQL, fail closed if the pinned source changes.
    prefix='CREATE TEMP TABLE '+table+' AS '
    for node in ast.walk(ast.parse(inspect.getsource(fn))):
        if not isinstance(node,ast.Call) or not node.args:continue
        n=node.args[0]
        if isinstance(n,ast.Constant) and isinstance(n.value,str):s=n.value
        elif isinstance(n,ast.JoinedStr) and all(isinstance(x,ast.Constant) for x in n.values):
            s=''.join(x.value for x in n.values)
        else:continue
        if s.startswith(prefix):return s.replace('CREATE TEMP TABLE ','CREATE TABLE ',1)
    raise RuntimeError('pinned SQL not found: '+table)

class HistoricalIndex:
    """Restartable database, one index per anchor+held+CEP snapshot.
    Ref-sharding makes full DISTINCT key expansion bounded. All frequencies
    count distinct (ref,route,key) across the ENTIRE allowed dictionary.
    """
    def __init__(self,a,c,u,plan,held,side):
        self.a=a;self.c=c;self.u=u;self.plan=plan
        eps,_,au,_=u.d.paths(c,plan)
        ap=[side[m] for m in u.b.months(plan['anchor'])]
        sources=[u.b.checked(c.v2,x) for x in eps+au]+[stat(held)]+[stat(x) for x in ap]
        self.fp=dict(code=sha(__file__),uf=c.uf,anchor=plan['anchor'],held=stat(held),
                     sources=sources,params=c.params,duckdb=duckdb.__version__,shards=a.index_shards)
        sig=hashlib.sha256(json.dumps(self.fp,sort_keys=True).encode()).hexdigest()[:20]
        self.root=safe_dir(a.cache/(c.uf+'_'+sig));self.path=self.root/'historical.duckdb'
        self.eps=eps;self.au=au;self.ap=ap;self.held=held
    def build(self):
        a,c,u=self.a,self.c,self.u;start=time.monotonic()
        marker=self.root/'manifest.json'
        if marker.exists():need(read(marker)==self.fp,'historic fingerprint mismatch')
        else:
            need(not self.path.exists(),'untracked index')
            atomic(marker,self.fp)
        done=self.root/'complete.json'
        if done.exists():
            r=read(done);need(r['fingerprint']==self.fp and r['db']==stat(self.path),'completed index changed')
            v.verify(self.fp['sources']);log('INDEX_REUSE',c.uf,r['counts'])
            return dict(uf=c.uf,anchor=self.plan['anchor'],build_minutes=r['build_seconds']/60,cache_gb=self.path.stat().st_size/1e9,**r['counts'])
        db=con(a,self.path,threads=a.index_threads)
        try:
            db.execute('CREATE TABLE IF NOT EXISTS build_steps(step VARCHAR PRIMARY KEY, seconds DOUBLE)').fetchall()
            def step(name,sql):
                if db.execute('SELECT count(*) FROM build_steps WHERE step=?',[name]).fetchone()[0]:return
                guard(a);tm=time.monotonic();log('INDEX_START',c.uf,name)
                db.execute('BEGIN').fetchall()
                try:
                    db.execute(sql).fetchall()
                    db.execute('INSERT INTO build_steps VALUES (?,?)',[name,time.monotonic()-tm]).fetchall()
                    db.execute('COMMIT').fetchall()
                except BaseException:
                    db.execute('ROLLBACK').fetchall();raise
                db.execute('CHECKPOINT').fetchall()
                log('INDEX_DONE',c.uf,name,round((time.monotonic()-tm)/60,2),'min',round(self.path.stat().st_size/1e9,2),'GB')
                guard(a)
            step('anc',f"""CREATE TABLE anc AS SELECT e.*,hash(e.ref)%{a.index_shards} _v5b_shard
                FROM {pq(self.eps)} e JOIN {pq(self.au)} g USING(ref)
                WHERE g.ok AND NOT EXISTS(SELECT 1 FROM {pq([self.held])} h WHERE h.ref=e.ref)
                ORDER BY _v5b_shard,ref,m0,m1,eid""")
            need(db.execute("SELECT count(*) FROM anc WHERE ref IS NULL OR NOT regexp_full_match(ref,'[0-9a-f]{64}')").fetchone()[0]==0,
                 'non-reference historic identity')
            step('bounds','CREATE TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,count(*) ne FROM anc GROUP BY ref')
            step('keys_schema','CREATE TABLE ak(id VARCHAR,rota VARCHAR,chave VARCHAR)')
            for i in range(a.index_shards):
                db.execute(f'CREATE OR REPLACE TEMP VIEW part_anc AS SELECT * FROM anc WHERE _v5b_shard={i}').fetchall()
                step(f'keys_{i:03d}',f'INSERT INTO ak SELECT * FROM ({u.d.v3m.keys("part_anc","ref",False,False)}) ORDER BY chave,id')
            broad="('MC','MD','CD','CM','FR')"
            step('kfreq',f"""CREATE TABLE kfreq AS SELECT chave,any_value(rota) rota,count(*)::BIGINT nf FROM ak
                GROUP BY chave HAVING count(*)<=CASE WHEN any_value(rota) IN {broad} THEN {c.params['broad_freq']} ELSE {c.params['strong_freq']} END""")
            # Physical index only retains allowed keys; no low-frequency
            # count is recomputed from a sample of the dictionary.
            step('ak_kept','CREATE TABLE ak_kept AS SELECT a.* FROM ak a SEMI JOIN kfreq USING(chave) ORDER BY chave,id')
            step('flow',source_sql(u.d.v3m.candidate,'flow'))
            step('therapy',source_sql(u.d.v3m.candidate,'therapy'))
            step('last_ep','CREATE TABLE last_ep AS SELECT * EXCLUDE(_v5b_shard) FROM anc QUALIFY row_number() OVER(PARTITION BY ref ORDER BY m1 DESC,eid)=1')
            step('cep_best',f"""CREATE TABLE cep_best AS WITH idx AS (
                SELECT DISTINCT e.ref,e.eid,s.cep,e.m1,b.sx,b.blo,b.bhi
                FROM anc e JOIN {pq(self.ap)} s USING(eid) JOIN bounds b ON b.ref=e.ref)
                SELECT * FROM idx QUALIFY row_number() OVER(PARTITION BY ref,cep ORDER BY m1 DESC,eid)=1""")
            counts=dict((z,int(db.execute('SELECT count(*) FROM '+z).fetchone()[0]))
                        for z in ('anc','bounds','ak_kept','kfreq','cep_best'))
            elapsed=db.execute('SELECT sum(seconds) FROM build_steps').fetchone()[0]
            db.execute('CHECKPOINT').fetchall()
        finally:db.close()
        v.verify(self.fp['sources'])
        atomic(self.root/'complete.json',dict(fingerprint=self.fp,db=stat(self.path),counts=counts,build_seconds=elapsed))
        log('INDEX_READY',c.uf,round((time.monotonic()-start)/60,2),counts)
        return dict(uf=c.uf,anchor=self.plan['anchor'],build_minutes=elapsed/60,cache_gb=self.path.stat().st_size/1e9,**counts)
    def check_target(self,db,sample):
        # No real CNS/truth, no new masking scenario: all sampled refs are
        # impossible sentinels so the old per-sample exclusion is a no-op.
        n,bad=db.execute(f"""SELECT count(*),count(*) FILTER(WHERE ref IS DISTINCT FROM 'UNLABELLED_V5A:'||eid)
            FROM {pq([sample])}""").fetchone()
        need(n>0 and bad==0,'index can only be applied to unlabelled V5A targets')
    def proxy(self,db,sample):
        done=read(self.root/'complete.json');need(done['fingerprint']==self.fp and stat(self.path)==done['db'],'index incomplete/mutated')
        self.check_target(db,sample)
        db.execute('ATTACH '+q(self.path)+' AS v5bi (READ_ONLY)').fetchall()
        return IndexConnection(db)
    @contextlib.contextmanager
    def accelerated(self):
        u=self.u
        original_v3=u.d.v3m.candidate
        original_aug=u.d.augment
        baseline_connect=u.b.connect
        def cv3(db,folder,par,plan,eps,ts,aa,ta,sample,held):
            need(plan==self.plan and stat(held)==self.fp['held'],'index scenario changed')
            return original_v3(self.proxy(db,sample),folder,par,plan,eps,ts,aa,ta,sample,held)
        def aug(c,plan,sample,held,*ar,**kw):
            need(plan==self.plan and stat(held)==self.fp['held'],'index scenario changed')
            def connector(ctx,spill):
                db=baseline_connect(ctx,spill)
                try:return self.proxy(db,sample)
                except BaseException:db.close();raise
            with patch.object(u.b,'connect',side_effect=connector):
                return original_aug(c,plan,sample,held,*ar,**kw)
        with patch.object(u.d.v3m,'candidate',side_effect=cv3),patch.object(u.d,'augment',side_effect=aug):
            yield

class IndexConnection:
    """Replace only invariant SQL tables; all target-dependent SQL unchanged."""
    def __init__(self,db):self.db=db
    def __getattr__(self,k):return getattr(self.db,k)
    def execute(self,sql,*ar,**kw):
        m=re.match(r'CREATE TEMP TABLE (\w+) AS ',sql,re.I)
        if m:
            name=m.group(1)
            static={'base_anc':'SELECT * EXCLUDE(_v5b_shard) FROM v5bi.anc',
                    'anc':'SELECT * EXCLUDE(_v5b_shard) FROM v5bi.anc',
                    'historical_refs':'SELECT ref FROM v5bi.bounds','known_refs':'SELECT ref FROM v5bi.bounds',
                    'bounds':'SELECT * FROM v5bi.bounds','ak':'SELECT * FROM v5bi.ak_kept',
                    'kfreq':'SELECT * FROM v5bi.kfreq','flow':'SELECT * FROM v5bi.flow',
                    'therapy':'SELECT * FROM v5bi.therapy','last_ep':'SELECT * FROM v5bi.last_ep',
                    'cep_index':'SELECT * FROM v5bi.cep_best','cep_best':'SELECT * FROM v5bi.cep_best'}
            if name in static:
                res=self.db.execute('CREATE TEMP VIEW '+name+' AS '+static[name],*ar,**kw);res.fetchall();return res
        if sql=='DROP TABLE base_anc':sql='DROP VIEW base_anc'
        res=self.db.execute(sql,*ar,**kw)
        if re.match(r'^(CREATE|DROP|SET)\b',sql,re.I):res.fetchall()
        return res

def compare(db,left,right,keys):
    # Exact identity/categorical comparison, tiny tolerances only for floats.
    # No individual values are reported.
    cols=lambda p:db.execute('DESCRIBE SELECT * FROM '+pq([p])).fetchall()
    l,r=cols(left),cols(right);need([(x[0],x[1]) for x in l]==[(x[0],x[1]) for x in r],'schema differs in replay')
    def quote(x):return '"'+x.replace('"','""')+'"'
    n1,n2=[db.execute(f'SELECT count(*) FROM {pq([p])}').fetchone()[0] for p in (left,right)]
    using=','.join(quote(x) for x in keys)
    for p,n in ((left,n1),(right,n2)):
        need(db.execute('SELECT count(*) FROM (SELECT '+using+' FROM '+pq([p])+' GROUP BY '+using+')').fetchone()[0]==n,'duplicate replay grain')
    ex=[];numeric=[]
    for col,typ,*_ in l:
        if col in keys:continue
        x='l.'+quote(col);y='r.'+quote(col)
        if typ in ('DOUBLE','FLOAT','REAL'):
            # CASE also handles NULL and non-finite scores explicitly.
            finite=f'isfinite({x}) AND isfinite({y})'
            ex.append(f'(CASE WHEN {finite} THEN abs({x}-{y})>1e-8*(1+greatest(abs({x}),abs({y}))) ELSE {x} IS DISTINCT FROM {y} END)')
            numeric.append(f'coalesce(max(CASE WHEN {finite} THEN abs({x}-{y}) ELSE 0 END),0)')
        else:ex.append(f'{x} IS DISTINCT FROM {y}')
    k=quote(keys[0]);using=','.join(quote(x) for x in keys)
    expr=' OR '.join([f'l.{k} IS NULL',f'r.{k} IS NULL']+ex)
    select='count(*),count(*) FILTER(WHERE '+expr+')'
    if numeric:select+=','+(numeric[0] if len(numeric)==1 else 'greatest('+','.join(numeric)+')')
    rr=db.execute(f'SELECT {select} FROM {pq([left])} l FULL OUTER JOIN {pq([right])} r USING({using})').fetchone()
    return dict(old_rows=n1,new_rows=n2,differences=int(rr[1]),max_float_diff=float(rr[2] or 0) if numeric else 0.,
                equivalent=bool(n1==n2==rr[0] and rr[1]==0))

def original_block(a,c,u,sp,pl,held,side,old):
    # Original V5A marker validation is reused without writing old files.
    # Used only if both old V3/V4 pair checkpoints exist.
    if not (old/'v3/done.json').exists() or not (old/'v4/done.json').exists():return None
    # d.pair_v3 and d.augment validate their own input fingerprints, in
    # particular the *original sentinel-profile path* supplied by V5A.
    return u.g.pair_block(c,pl,Path(sp['path']),held,old/'v3',old/'v4',side,sp['groups'],True)

def index_phase(a,uf,report):
    start=time.monotonic()
    c,u,plans,held,fr,chain,idx,svd,pols,fp=v.configure_model(a,uf)
    c.start=a.start;c.budget_min=(a.deadline-a.start)/60;c.max_rss_gib=a.max_rss_gib
    oldroot=A5/'private'/'inference'/uf/'private'
    iv=read(oldroot/'target_inventory.json');v.verify(iv['artifacts'])
    eligible=[sp for sp in iv['samples'] if sp['scenario']=='LATE']
    old_complete=[sp for sp in eligible if (oldroot/'blocks'/sp['name']/'prediction.json').exists()]
    def actual(sp):
        old=oldroot/'blocks'/sp['name']
        return (old/'v4/done.json').exists() and (old/'v3/done.json').exists()
    replay=[sp for sp in old_complete if actual(sp)]
    # SP: only actual completed inference blocks, not temporal abstentions.
    if uf=='SP':
        replay=[sp for sp in replay if not read(oldroot/'blocks'/sp['name']/'prediction.json').get('hotfix_reason')]
    need(len(replay)>=2,'need at least two completed actual inference blocks')
    chosen=[replay[0],replay[-1]]
    report['old_late_blocks']=len(old_complete);report['planned_late_blocks']=len(eligible)
    pl=plans['LATE']
    side=u.n.sidecars(c,pl) if uf=='GO' else u.f.sidecars(c,pl)
    c.fast_temporal={sp['name']:{'skip_all':False} for sp in eligible}
    index=HistoricalIndex(a,c,u,pl,held,side)
    ir=index.build()
    v.save_tsv(a.output/f'{uf}_indice.tsv',[ir])
    # Use fast NVMe for temporary DuckDB operations; DB cache is separately
    # mounted read-only by the index wrapper.
    with contextlib.ExitStack() as stack:
        oldconn=u.g.orig_connect
        import tempfile
        tmp=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='query_',dir=a.cache)))
        def factory(ctx,spill):
            guard(a);td=Path(tempfile.mkdtemp(dir=tmp))
            db=oldconn(ctx,td)
            db.execute("SET max_temp_directory_size='120GB'").fetchall()
            return db
        stack.enter_context(patch.object(u.g,'orig_connect',side_effect=factory))
        stack.enter_context(index.accelerated())
        benchmark=[]
        for sp in chosen:
            guard(a);nm=sp['name'];dest=c.p/'blocks'/nm;old=oldroot/'blocks'/nm
            log('BENCHMARK_START',uf,nm)
            bmark=dest/'benchmark.json'
            if bmark.exists():
                row=read(bmark);v.verify(row['new_stats']);v.verify(row['old_stats']);benchmark.append(row['summary']);continue
            begin=time.monotonic()
            v.infer_block(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
            seconds=time.monotonic()-begin
            db=con(a,memory='4GB')
            oldfiles=[];newfiles=[];details={}
            try:
                for name,keys in (('v3/pairs.parquet',['eid','ref']),('v3/targets.parquet',['eid']),
                                  ('v4/features.parquet',['eid','ref']),('v4/targets.parquet',['eid']),
                                  ('predictions.parquet',['eid'])):
                    p1=old/name;p2=dest/name;need(p1.exists() and p2.exists(),'replay artifact missing')
                    oldfiles.append(stat(p1));newfiles.append(stat(p2))
                    details[name]=compare(db,p1,p2,keys)
            finally:db.close()
            row=dict(uf=uf,bloco=nm,groups=sp['groups'],seconds=seconds,pass_equivalence=all(x['equivalent'] for x in details.values()),
                     differences=sum(x['differences'] for x in details.values()),max_float_diff=max(x['max_float_diff'] for x in details.values()))
            atomic(bmark,dict(summary=row,details=details,old_stats=oldfiles,new_stats=newfiles))
            benchmark.append(row);log('BENCHMARK_DONE',row)
            v.save_tsv(a.output/f'{uf}_benchmark.tsv',benchmark)
        v.save_tsv(a.output/f'{uf}_benchmark.tsv',benchmark)
        report['benchmark']=benchmark
        if not all(x['pass_equivalence'] for x in benchmark):
            report['status']='EQUIVALENCE_FAILED';return
        report['status']='BENCHMARK_PASS'
        # GO remains untouched. SP missing blocks are staged under V5B only
        # after exact replay of the frozen decisions. Later integration needs
        # explicit reconciliation of both manifests, not rewriting V5A.
        if uf!='SP':return
        original_pair=u.g.pair_block
        def cached_pair(ctx,plan,sample,h,v3dir,v4dir,ss,cap,dev):
            nm=Path(sample).stem;prev=oldroot/'blocks'/nm
            if (prev/'v3/done.json').exists() and (prev/'v4/done.json').exists():
                # The existing marker is validated by the original g.pair_block.
                return original_pair(ctx,plan,sample,h,prev/'v3',prev/'v4',ss,cap,dev)
            return original_pair(ctx,plan,sample,h,v3dir,v4dir,ss,cap,dev)
        rr=[]
        def progress():
            seen={x['bloco'] for x in rr}
            for x in eligible:
                if x['name'] in seen or (oldroot/'blocks'/x['name']/'prediction.json').exists():continue
                pdst=c.p/'blocks'/x['name']/'predictions.parquet';mark=pdst.parent/'prediction.json'
                if not mark.exists():continue
                v.verify(read(mark)['files'])
                db=duckdb.connect()
                try:r=v.rows(db,f"""SELECT count(*) grupos,count(*) FILTER(WHERE with_candidate) com_candidato,
                    count(m_ref) m,count(screen_ref) screen,count(prata_ref) prata,count(*) FILTER(WHERE conflict) conflito FROM {pq([pdst])}""")[0]
                finally:db.close()
                rr.append(dict(uf=uf,bloco=x['name'],**r))
            v.save_tsv(a.output/'SP_novos_blocos.tsv',rr,['uf','bloco','grupos','com_candidato','m','screen','prata','conflito'])
            report['new_blocks']=len(rr);report['new_groups']=sum(x['grupos'] for x in rr)
            report['old_late_blocks']=len(old_complete)
            atomic(a.output/'SP_indice_status.json',report)
        # Avoid repeated full QC scans. Refresh public aggregate after each block.
        progress()
        with patch.object(u.g,'pair_block',side_effect=cached_pair):
            for sp in eligible:
                guard(a)
                if (oldroot/'blocks'/sp['name']/'prediction.json').exists():continue
                if (c.p/'blocks'/sp['name']/'prediction.json').exists():continue
                log('V5B_SCORE_START',uf,sp['name'],sp['groups'])
                v.infer_block(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
                log('V5B_SCORE_DONE',uf,sp['name']);progress()
        progress();report['status']='LATE_STAGED'

# ---------- longitudinal DEV (never independent TEST) ----------
def stable_rep(z):
    # One row/person across scenarios; deterministic before model scores.
    order=pd.util.hash_pandas_object(z[['scenario','eid']],index=False).to_numpy()
    return z.iloc[np.argsort(order,kind='stable')].drop_duplicates('truth').index.to_numpy()

def dev_load(a,uf,freeze,role):
    """Retain all groups incl. those with no surviving candidate. V4D DEV
    caches already existed before the V4G bucket. New training uses only
    bucket<90 targets and candidate refs. Old pool counts remain conservative;
    no claim of equal shortlist to regenerated reserve-masked data.
    """
    blocks=freeze['blocks'][uf];zs={'FIT':d.FIT,'GATE':d.GATE,'CAL':d.CAL}[role]
    cap={'FIT':a.fit_groups,'GATE':a.gate_groups,'CAL':a.cal_groups}[role]
    xs=[];ys=[];es=[];tt=[];offset=0;schema=None;pcn=None
    db=con(a,memory='8GB')
    try:
        for z in zs:
            guard(a);need(z in blocks,'missing DEV '+z)
            fp,tp,base,v3p=blocks[z];f=Path(fp);tar=Path(tp);vp=Path(v3p)
            # The freeze binds each input artifact. Filter held bucket at SQL
            # boundary; no target truth or predictor row from bucket>=90 enters ML.
            bucket=lambda x:"hash('v4g_person_20261222:'||"+x+")%100"
            db.execute(f"""CREATE OR REPLACE TEMP TABLE chosen AS
                SELECT * FROM {pq([tar])} WHERE {bucket('truth')}<90
                QUALIFY row_number() OVER(PARTITION BY truth ORDER BY hash('v5b_episode:'||eid),eid)=1
                ORDER BY hash('v5b_groups:'||truth),truth LIMIT {cap}""").fetchall()
            # Avoid opening a legacy reserve even though source already excluded it.
            held=ROOT/'med_traj_v3_go_sp_20261215/private/reserve/heldout.parquet'
            if getattr(a,'dev_bundle_verified',False):
                # The separate worker accepts only the content-hashed,
                # source-filtered DEV bundle; the held list is never copied.
                not_held='TRUE'
            else:
                need(db.execute(f'SELECT count(*) FROM chosen c JOIN {pq([held])} h ON c.truth=h.ref').fetchone()[0]==0,'V3 reserve in DEV')
                not_held=f'NOT EXISTS(SELECT 1 FROM {pq([held])} h WHERE h.ref=f.ref)'
            targets=db.execute('SELECT * FROM chosen ORDER BY eid').fetchdf()
            if len(targets)==0:
                log('DEV_EMPTY',uf,role,z);continue
            targets['known']=targets.known.astype(bool)
            targets['scenario']=z
            targets['pcdts']=targets.cids.map(lambda x:tuple(sorted({o.CID_MAP[k] for k in x if k in o.CID_MAP})) if x is not None and not isinstance(x,float) else ())
            extra=list(d.EXTRA);fs=list(base)+['v3_present']+['v3_'+k for k in extra];t.safe_features(fs)
            if schema is None:schema=fs
            need(schema==fs,'DEV feature mismatch')
            p=db.execute(f"""SELECT f.eid,f.ref,f.y,{','.join('f.'+k for k in base)},(v.ref IS NOT NULL)::INTEGER v3_present,
                {','.join(f'coalesce(try_cast(v.{k} AS DOUBLE),-1.) v3_{k}' for k in extra)}
                FROM {pq([f])} f JOIN chosen c USING(eid)
                LEFT JOIN {pq([vp])} v ON f.eid=v.eid AND f.ref=v.ref
                WHERE {bucket('f.ref')}<90 AND {not_held}
                ORDER BY f.eid,f.ref""").fetchdf()
            need(not p.duplicated(['eid','ref']).any(),'DEV pair grain')
            ep=pd.Index(targets.eid).get_indexer(p.eid);need((ep>=0).all(),'DEV target alignment')
            truth=targets.truth.to_numpy()[ep];kn=targets.known.to_numpy()[ep]
            need(np.array_equal(p.y.to_numpy(bool),(p.ref.to_numpy()==truth)&kn),'DEV truth mismatch')
            px,pcn=t.pc_features(targets)
            x=np.nan_to_num(p[fs].to_numpy(np.float32),nan=-1.,posinf=-1.,neginf=-1.)
            xs.append(np.column_stack((x,px[ep])).astype(np.float32,copy=False));ys.append(p.y.to_numpy(np.int8));es.append(ep.astype(np.int32)+offset)
            offset+=len(targets);tt.append(targets.drop(columns='cids'))
            log('DEV_LOAD',uf,role,z,len(targets),len(p),int(p.y.sum()))
            del p,targets,x,px;gc.collect()
    finally:db.close()
    need(schema is not None and len(xs)>0,'no DEV pairs')
    X=np.concatenate(xs);y=np.concatenate(ys);ep=np.concatenate(es);targets=pd.concat(tt,ignore_index=True)
    del xs,ys,es,tt;gc.collect()
    return dict(X=X,y=y,ep=ep,t=targets,names=schema+pcn,raw_n=len(schema))

def rank_model(a,kind):
    if kind=='HGB':return HistGradientBoostingClassifier(max_iter=160,max_leaf_nodes=31,min_samples_leaf=50,learning_rate=.07,l2_regularization=5,early_stopping=False,random_state=51321)
    cls=RandomForestClassifier if kind=='RF' else ExtraTreesClassifier
    return cls(n_estimators=a.trees,max_depth=19 if kind=='RF' else 22,min_samples_leaf=8,max_features=.7,n_jobs=a.ml_threads,random_state=51321)

def rep_fit(X):
    sc=StandardScaler().fit(X)
    z=np.clip(sc.transform(X),-12,12).astype(np.float32)
    sv=TruncatedSVD(n_components=min(32,z.shape[1]-1,z.shape[0]-1),random_state=51322,n_iter=5).fit(z)
    return sc,sv

def rep(X,kind,tr,raw_n):
    if kind=='PC_ABLATION':return X[:,:raw_n]
    if kind=='RAW':return X
    sc,sv=tr
    z=np.clip(sc.transform(X),-12,12).astype(np.float32)
    return np.column_stack([X,sv.transform(z).astype(np.float32)])

def top_table(D,scores):
    p=np.asarray(scores,float);ep=D['ep'];x=D['X'];target=D['t'];n=len(target);names=D['names']
    # Input pairs sorted by eid/ref per scenario; tie breaker is stable pair index.
    order=np.lexsort((np.arange(len(ep)),-p,ep));ee=ep[order]
    first=np.r_[True,ee[1:]!=ee[:-1]] if len(ee) else np.empty(0,bool)
    lead=order[first];ids=ep[lead];runner_ix=np.flatnonzero(first)+1;runner_ix=runner_ix[runner_ix<len(order)]
    runner_ix=runner_ix[ee[runner_ix]==ee[runner_ix-1]]
    ri=order[runner_ix];runner=ep[ri]
    score=np.zeros(n,float);second=np.zeros(n,float);score[ids]=p[lead];second[runner]=p[ri]
    good=np.zeros(n,bool);good[ids]=D['y'][lead].astype(bool)
    has=np.zeros(n,bool);has[ids]=True
    top=np.full((n,len(names)),-1.,np.float32);top[ids]=x[lead]
    pos={k:i for i,k in enumerate(names)}
    gap=top[:,pos['gap_months']]
    hard=has&(target.ncand.to_numpy()<=64)&(target.cep_n.to_numpy()<=64)&(target.union_n.to_numpy()<=64)&(top[:,pos['sex_match']]==1)&(gap>=0)&(gap<=36)&(score-second>1e-9)
    clinical=(top[:,pos['cep_overlap_n']]>0)&(top[:,pos['birth_gap']]<=2)&(top[:,pos['last_meds_j']]>=.5)&(top[:,pos['last_cids_j']]>=.5)
    dual=(top[:,pos['base_present']]==1)&(top[:,pos['cep_present']]==1)
    pool=target.union_n.to_numpy()<=8
    mat=np.column_stack((top,score,second,score-second,target[['ncand','cep_n','union_n','cep_target_n']].to_numpy(np.float32),
                         has,clinical,dual,pool)).astype(np.float32)
    return dict(gap=gap,score=score,margin=score-second,hard=hard,good=good,clinical=clinical,dual=dual,pool=pool,X=mat)

def gate_fit(a,X,y,known):
    if y.sum()<40 or (~y).sum()<40:return None
    m=HistGradientBoostingClassifier(max_iter=140,max_leaf_nodes=15,min_samples_leaf=45,learning_rate=.06,l2_regularization=6,early_stopping=False,random_state=51323)
    with threadpool_limits(limits=a.ml_threads):
        return m.fit(X,y.astype(int),sample_weight=np.where(known,1.,32.))
def band_mask(top,band):
    lo,hi=BANDS[band]
    return top['hard']&(top['gap']>=lo)&(top['gap']<=hi)
def gate_oof(a,D,G,A,top,atop):
    # Pair ranker is fitted on separate FIT people. Gate trained within
    # five patient-group folds; independent CAL is never used for threshold tuning.
    n=len(G['t']);out=np.zeros(n,float);folds=np.full(n,-1,int)
    audit=np.zeros(len(A['t']),float);models={}
    known=G['t'].known.to_numpy(bool)
    for i,(tr,va) in enumerate(GroupKFold(n_splits=5).split(np.zeros(n),groups=G['t'].truth)):
        guard(a);need(set(G['t'].truth.iloc[tr]).isdisjoint(G['t'].truth.iloc[va]),'gate fold overlap')
        folds[va]=i
        global_ids=tr[top['hard'][tr]];glob=gate_fit(a,top['X'][global_ids],top['good'][global_ids],known[global_ids])
        for b in BANDS:
            m=band_mask(top,b);trb=tr[m[tr]];vb=va[m[va]]
            obj=gate_fit(a,top['X'][trb],top['good'][trb],known[trb]) if len(trb)>=600 else None
            obj=glob if obj is None else obj
            if obj is not None and len(vb):
                with threadpool_limits(limits=a.ml_threads):out[vb]=obj.predict_proba(top['X'][vb])[:,1]
        log('GATE_FOLD',i,len(tr),len(va));del glob;gc.collect()
    need((folds>=0).all(),'missing grouped fold')
    tr=np.flatnonzero(top['hard']);glob=gate_fit(a,top['X'][tr],top['good'][tr],known[tr])
    for b in BANDS:
        ix=np.flatnonzero(band_mask(top,b));va=np.flatnonzero(band_mask(atop,b))
        model=gate_fit(a,top['X'][ix],top['good'][ix],known[ix]) if len(ix)>=600 else None
        models[b]=glob if model is None else model
        if models[b] is not None and len(va):
            with threadpool_limits(limits=a.ml_threads):audit[va]=models[b].predict_proba(atop['X'][va])[:,1]
    return out,audit,folds,models

def apply(top,prob,policy):
    if policy is None:return np.zeros(len(prob),bool)
    m=band_mask(top,policy['band'])
    if policy['rule']!='ALL':m&=top[policy['rule']]
    return m&(top['score']>=policy['score'])&(top['margin']>=policy['margin'])&(prob>=policy['gate'])

def select_policy(G,top,prob,band,indices,tier):
    # Grid of prefix counts, using only one fixed representative per patient.
    # All targets, including no candidate, remain in the denominators.
    target=G['t'].iloc[indices];kn,na,ma=t.reasons(target)
    nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    score=top['score'][indices];margin=top['margin'][indices];g=prob[indices];ok=top['good'][indices]
    bm=band_mask(top,band)[indices];best=None;bestkey=None
    if min(nk,nn,nm)<400:return None
    yc=np.column_stack((kn&ok,kn&~ok,na,ma)).astype(np.int64)
    for rule in ('ALL','clinical','dual','pool'):
        seed=bm if rule=='ALL' else bm&top[rule][indices]
        for s in (.5,.8,.95,.99):
          for m in (.02,.10,.30):
            kk=np.flatnonzero(seed&(score>=s)&(margin>=m))
            if len(kk)<400:continue
            kk=kk[np.argsort(-g[kk],kind='stable')]
            end=np.r_[np.flatnonzero(g[kk][1:]!=g[kk][:-1]),len(kk)-1]
            # Deterministic quantiles + high-confidence tail; no audit tuning.
            if len(end)>400:end=np.unique(np.r_[end[np.linspace(0,len(end)-1,300,dtype=int)],end[:100]])
            cnt=np.cumsum(yc[kk],axis=0)[end]
            met=t.metrics_counts(*cnt.T,nk,nn,nm)
            if tier=='GOLD':qual=met['strict_math']
            elif tier=='SCREEN':qual=met['dev_screen']
            else:
                cut=.99 if tier=='PRATA99' else .98
                qual=(met['accepted']>=400)&(met['precision']>=cut)&(met['ci95_lower']>=cut)
            for j in np.flatnonzero(qual):
                key=(int(met['correct'][j]),float(met['projected_ppv_l95_05'][j]),float(met['ci95_lower'][j]))
                if bestkey is None or key>bestkey:
                    bestkey=key;best=dict(band=band,rule=rule,score=s,margin=m,gate=float(g[kk[end[j]]]),tier=tier)
    return best

def evaluation(uf,exp,phase,D,top,prob,policies,folds=None):
    target=D['t'];reports=[];pc=[]
    # Pooled estimate uses one deterministic representative per person.
    subsets=[('ALL',stable_rep(target))]+[(str(z),np.flatnonzero(target.scenario.eq(z))) for z in sorted(target.scenario.unique())]
    for tier in ('GOLD','SCREEN','PRATA99','PRATA98'):
        ps=policies[tier]
        allmask=np.zeros(len(target),bool)
        for band in BANDS:allmask|=apply(top,prob,ps.get(band))
        for band in (*BANDS,'UNION'):
            mask=allmask if band=='UNION' else apply(top,prob,ps.get(band))
            for z,ix in subsets:
                v0=t.met(target.iloc[ix],mask[ix],top['good'][ix])
                reports.append(dict(uf=uf,experiment=exp,phase=phase,scenario=z,tier=tier,band=band,policy_selected=any(ps.values()) if band=='UNION' else ps.get(band) is not None,**v0))
            if folds is not None and band=='UNION':
                for k in range(5):
                    ix=stable_rep(target);ix=ix[folds[ix]==k]
                    reports.append(dict(uf=uf,experiment=exp,phase=phase,scenario=f'FOLD_{k}',tier=tier,band=band,policy_selected=any(ps.values()),**t.met(target.iloc[ix],mask[ix],top['good'][ix])))
        if phase=='CAL_DEV':
            ix=stable_rep(target)
            pcdts=target.pcdts.iloc[ix].tolist()
            for protocol in sorted(set().union(*(set(x) for x in pcdts))|{'SEM_PCDT'}):
                ii=ix[np.array([not x if protocol=='SEM_PCDT' else protocol in x for x in pcdts],bool)]
                if len(ii):pc.append(dict(uf=uf,experiment=exp,phase=phase,pcdt=protocol,tier=tier,**t.met(target.iloc[ii],allmask[ii],top['good'][ii])))
    return reports,pc

def long_phase(a,uf,report):
    freeze=read(D4/'freeze.json');v.verify(freeze['block_stats'])
    folder=safe_dir(a.output/'private'/'long'/uf)
    fprint=dict(manifest=a.msha,uf=uf,freeze=sha(D4/'freeze.json'),fit=a.fit_groups,gate=a.gate_groups,cal=a.cal_groups,trees=a.trees)
    plan=folder/'manifest.json'
    if plan.exists():need(read(plan)==fprint,'long manifest mismatch')
    else:atomic(plan,fprint)
    results=[];pc=[];sels=[]
    def flush():
        v.save_tsv(a.output/f'{uf}_metricas.tsv',results);v.save_tsv(a.output/f'{uf}_pcdt.tsv',pc)
        v.save_tsv(a.output/f'{uf}_seletores.tsv',sels)
        report['experiments_complete']=sum((folder/(x+'_result.json')).exists() for x in EXPERIMENTS)
        report['experiments_planned']=len(EXPERIMENTS)
        atomic(a.output/f'{uf}_long_status.json',report)
    def add(r):
        results.extend(r['metrics']);pc.extend(r['pcdt']);sels.extend(r['selectors'])
    for x in EXPERIMENTS:
        mark=folder/(x+'_result.json')
        if mark.exists():
            r=read(mark);need(r['fingerprint']==fprint,'changed long checkpoint');add(r)
    flush()
    if report['experiments_complete']==len(EXPERIMENTS):report['status']='COMPLETE_DEV';flush();return
    F=dev_load(a,uf,freeze,'FIT');G=dev_load(a,uf,freeze,'GATE');A=dev_load(a,uf,freeze,'CAL')
    need(F['names']==G['names']==A['names'],'cross-role feature schema')
    roles=[set(x['t'].truth) for x in (F,G,A)]
    need(not (roles[0]&roles[1] or roles[0]&roles[2] or roles[1]&roles[2]),'FIT/GATE/CAL person leakage')
    v.save_tsv(a.output/f'{uf}_amostragem.tsv',[dict(uf=uf,role=r,scenario=z,groups=len(x['t'][x['t'].scenario==z]),
            known=int(x['t'].loc[x['t'].scenario==z,'known'].sum()),pairs=int(np.sum(x['t'].scenario.to_numpy()[x['ep']]==z)))
            for r,x in zip(('FIT','GATE','CAL'),(F,G,A)) for z in sorted(x['t'].scenario.unique())])
    # Fit all preprocessing exclusively on FIT pairs.
    trpath=folder/'transform.joblib';tr=load_file(trpath,fprint)
    if tr is None:
        guard(a)
        with threadpool_limits(limits=a.ml_threads):tr=rep_fit(F['X'])
        checkpoint_file(trpath,tr,fprint)
    score_cache={}
    neg=np.bincount(F['ep'][F['y']==0],minlength=len(F['t']))
    weights=np.where(F['y']==1,1.,np.where(F['t'].known.to_numpy()[F['ep']],3.,24.)/np.maximum(1,neg[F['ep']]))
    for exp in EXPERIMENTS:
        guard(a)
        done=folder/(exp+'_result.json');kind,repr0=exp.split('_',1)
        if exp=='HGB_PC_ABLATION':repr0='PC_ABLATION'
        if done.exists() and (kind=='ENS' or not any(not (folder/(z+'_result.json')).exists() for z in EXPERIMENTS if z.startswith('ENS_') and z.endswith(repr0))):
            continue
        clock=time.monotonic();log('LONG_EXPERIMENT',uf,exp)
        if kind=='ENS':
            obj=None
            probs=[score_cache[(k,repr0)] for k in ('HGB','RF','ET')]
            gs=np.mean([x[0] for x in probs],axis=0);as_=np.mean([x[1] for x in probs],axis=0)
        else:
            path=folder/(exp+'_rank.joblib');obj=load_file(path,fprint)
            if obj is None:
                X=rep(F['X'],repr0,tr,F['raw_n']);obj=rank_model(a,kind)
                with threadpool_limits(limits=a.ml_threads):obj.fit(X,F['y'],sample_weight=weights)
                del X;gc.collect();checkpoint_file(path,obj,fprint)
            pp=[]
            for D in (G,A):
                guard(a);X=rep(D['X'],repr0,tr,D['raw_n'])
                with threadpool_limits(limits=a.ml_threads):pp.append(obj.predict_proba(X)[:,1].astype(np.float32))
                del X
            gs,as_=pp;score_cache[(kind,repr0)]=(gs,as_);del obj;gc.collect()
        if done.exists():continue
        top=top_table(G,gs);atop=top_table(A,as_)
        gp,ap,fold,gate=gate_oof(a,F,G,A,top,atop)
        policies={tier:{b:select_policy(G,top,gp,b,stable_rep(G['t']),tier) for b in BANDS}
                  for tier in ('GOLD','SCREEN','PRATA99','PRATA98')}
        rs,pcs=evaluation(uf,exp,'OOF_DEV',G,top,gp,policies,fold)
        r2,p2=evaluation(uf,exp,'CAL_DEV',A,atop,ap,policies)
        rows=[dict(uf=uf,experiment=exp,tier=tier,band=b,selected=p0 is not None,
                   rule=p0['rule'] if p0 else '',score=p0['score'] if p0 else '',margin=p0['margin'] if p0 else '',gate=p0['gate'] if p0 else '')
                   for tier,ps in policies.items() for b,p0 in ps.items()]
        checkpoint_file(folder/(exp+'_gate.joblib'),dict(models=gate,policies=policies),fprint)
        result=dict(fingerprint=fprint,metrics=rs+r2,pcdt=pcs+p2,selectors=rows,seconds=time.monotonic()-clock)
        atomic(done,result);add(result);flush()
        log('LONG_DONE',uf,exp,round(result['seconds']/60,2),'minutes')
        del top,atop,gate,gp,ap;gc.collect()
    report['status']='COMPLETE_DEV';flush()

def selftest():
    # Tests are local and synthetic, never open the lake.
    import tempfile
    with tempfile.TemporaryDirectory() as x:
        root=Path(x)
        db=duckdb.connect()
        db.execute('CREATE TABLE a AS SELECT 1 eid, 1.0::DOUBLE score, true ok UNION ALL SELECT 2,2.0,false').fetchall()
        v.copy(db,root/'a.parquet','SELECT * FROM a')
        v.copy(db,root/'b.parquet','SELECT * FROM a ORDER BY eid DESC')
        need(compare(db,root/'a.parquet',root/'b.parquet',['eid'])['equivalent'],'replay row-order test')
        v.copy(db,root/'b.parquet','SELECT eid,score+1 score,ok FROM a')
        need(not compare(db,root/'a.parquet',root/'b.parquet',['eid'])['equivalent'],'replay detects divergent attributes')
        db.close()
        idx=root/'i.duckdb';w=duckdb.connect(str(idx))
        w.execute("CREATE TABLE ak_kept(id VARCHAR, rota VARCHAR, chave VARCHAR); INSERT INTO ak_kept VALUES ('a','MC','xx')").fetchall()
        w.execute("CREATE TABLE kfreq AS SELECT 'xx' chave,'MC' rota,1::BIGINT nf").fetchall();w.close()
        db=duckdb.connect();db.execute('ATTACH '+q(idx)+' AS v5bi (READ_ONLY)').fetchall()
        proxy=IndexConnection(db)
        proxy.execute('CREATE TEMP TABLE ak AS SELECT 123 bogus')
        proxy.execute('CREATE TEMP TABLE kfreq AS SELECT 123 bogus')
        need(proxy.execute('SELECT id,nf FROM ak JOIN kfreq USING(chave)').fetchall()==[('a',1)],'cached SQL proxy')
        db.close()
        need('CREATE TABLE flow AS' in source_sql(d.v3m.candidate,'flow'),'flow SQL pin')
        need('CREATE TABLE therapy AS' in source_sql(d.v3m.candidate,'therapy'),'therapy SQL pin')
    names=['gap_months','sex_match','cep_overlap_n','birth_gap','last_meds_j','last_cids_j','base_present','cep_present']
    n=1500
    z=pd.DataFrame(dict(eid=[str(i) for i in range(n)],truth=[str(i) for i in range(n)],
         known=np.arange(n)<500,unknown_reason=np.repeat(['KNOWN','NATURAL','MASKED'],500),
         ncand=1,cep_n=1,union_n=1,cep_target_n=1,scenario='CAL',pcdts=[('012_ARU',)]*n))
    X=np.tile([8,1,1,0,1,1,1,1],(n,1)).astype(np.float32)
    D=dict(t=z,X=X,ep=np.arange(n),y=z.known.to_numpy(np.int8),names=names,raw_n=len(names))
    p=np.where(z.known,.999,.1);top=top_table(D,p)
    need(band_mask(top,'MEDIUM').all() and not band_mask(top,'RECENT').any(),'temporal bands')
    need(np.sum(top['good'])==500,'top truth')
    need(select_policy(D,top,p,'MEDIUM',stable_rep(z),'SCREEN') is not None,'development screen')
    need(select_policy(D,top,p,'MEDIUM',stable_rep(z),'GOLD') is None,'small zero-error sample no false gold')
    z2=pd.concat([z,z.assign(scenario='CAL_LONG')],ignore_index=True)
    need(len(stable_rep(z2))==n,'pooled patient denominator')
    print('SELFTEST_OK V5B: replay grain, SQL cache proxy, fixed patient denominator, temporal bands, conservative prior',flush=True)

def pack(a):
    # Whitelist aggregate artefacts only; never archive private directories,
    # candidate-level records, historical indices, models or any raw logs.
    from io import BytesIO
    names=['status.json','ranking_uf.tsv']
    for uf in ('GO','SP'):
        names += [f'{uf}_{x}' for x in ('indice.tsv','benchmark.tsv','indice_status.json','long_status.json',
             'metricas.tsv','pcdt.tsv','seletores.tsv','amostragem.tsv','novos_blocos.tsv','validacao_v4u.tsv','validacao_v4u_pcdt.tsv')]
    dest=a.pack.expanduser();dest.parent.mkdir(parents=True,exist_ok=True)
    temp=dest.with_suffix('.tmp')
    limit=9*1024**2;used=0;omitted=[]
    with tarfile.open(temp,'w:gz') as tar:
        for name in names:
            p=a.output/name
            if not p.is_file() or p.is_symlink():continue
            size=p.stat().st_size
            if size+used>limit:
                summary={'file':name,'bytes':size,'sha256':sha(p),'reason':'aggregate size cap'}
                if p.suffix=='.tsv':
                    with p.open() as f:
                        header=f.readline().rstrip('\n');summary['columns']=header.split('\t')
                        summary['rows']=sum(1 for _ in f)
                    # For oversized metrics keep the scientific essentials:
                    # pooled CAL and OOF results across temporal bands.
                    if name.endswith('_metricas.tsv'):
                        df=pd.read_csv(p,sep='\t')
                        df=df[df.scenario.eq('ALL')]
                        data=df.to_csv(sep='\t',index=False).encode()
                        if used+len(data)<limit:
                            ti=tarfile.TarInfo(name.replace('.tsv','_pooled.tsv'));ti.size=len(data);ti.mode=0o600
                            tar.addfile(ti,BytesIO(data));used+=len(data)
                omitted.append(summary);continue
            tar.add(p,arcname=name,recursive=False);used+=size
        data=json.dumps(dict(aggregate_only=True,omitted=omitted,uncompressed_bytes=used,run_manifest_sha256=sha(a.output/'manifest.json') if (a.output/'manifest.json').exists() else None),indent=2).encode()
        ti=tarfile.TarInfo('export_manifest.json');ti.size=len(data);ti.mode=0o600;tar.addfile(ti,BytesIO(data))
    os.replace(temp,dest);os.chmod(dest,0o600)
    log('EXPORTED',dest,dest.stat().st_size)

def main():
    os.umask(0o077)
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output',type=Path,default=ROOT/'pid_v5b_20261227')
    ap.add_argument('--cache',type=Path,default=Path('/var/tmp')/f'erlen_v5b_{os.getuid()}')
    ap.add_argument('--budget-min',type=int,default=600)
    ap.add_argument('--go-long-min',type=int,default=85)
    ap.add_argument('--sp-long-min',type=int,default=145)
    ap.add_argument('--go-index-min',type=int,default=60)
    ap.add_argument('--fit-groups',type=int,default=10000)
    ap.add_argument('--gate-groups',type=int,default=15000)
    ap.add_argument('--cal-groups',type=int,default=20000)
    ap.add_argument('--trees',type=int,default=160)
    ap.add_argument('--ml-threads',type=int,default=8)
    ap.add_argument('--memory',default='20GB')
    ap.add_argument('--index-threads',type=int,default=3)
    ap.add_argument('--index-shards',type=int,default=32)
    ap.add_argument('--min-free-gib',type=float,default=5)
    ap.add_argument('--max-rss-gib',type=float,default=25)
    ap.add_argument('--max-cache-gib',type=int,default=180)
    ap.add_argument('--index-only',action='store_true',help='bureta: delegate DEV to separate worker')
    ap.add_argument('--self-test',action='store_true')
    ap.add_argument('--pack',type=Path)
    a=ap.parse_args()
    if a.self_test:
        selftest();return
    need(a.output.resolve()==(ROOT/'pid_v5b_20261227').resolve(),'V5B output only')
    safe_dir(a.output)
    if a.pack:pack(a);return
    need(os.uname().nodename.split('.')[0]=='bureta','host must be bureta')
    need(30<=a.budget_min<=900 and min(a.go_long_min,a.sp_long_min,a.go_index_min)>=15
         and sum((a.go_long_min,a.sp_long_min,a.go_index_min))<a.budget_min,'invalid phase budgets')
    need(1<=a.ml_threads<=10 and 1<=a.index_threads<=4 and a.memory in ('16GB','18GB','20GB','22GB')
         and 5<=a.min_free_gib<=12 and 18<=a.max_rss_gib<=26 and 64<=a.max_cache_gib<=200
         and 8<=a.index_shards<=64 and 80<=a.trees<=256 and 1000<=min(a.fit_groups,a.gate_groups,a.cal_groups)
         and max(a.fit_groups,a.gate_groups,a.cal_groups)<=30000,'resource cap')
    need(a.cache.resolve()==Path('/var/tmp')/f'erlen_v5b_{os.getuid()}','NVMe cache path')
    safe_dir(a.cache);need(a.cache.stat().st_dev!=a.output.stat().st_dev,'cache must use separate filesystem')
    for key,mod in [('v5a',v),('fast',fast),('d',d)]:need(sha(mod.__file__)==PINS[key],key+' source hash')
    a.start=time.monotonic();a.deadline=a.start+a.budget_min*60
    a.code=sha(__file__);a.sql_threads=1;a.light_memory='4GB';a.chunk=10000;a.go_min=a.budget_min
    # Model functions need these attributes but no V5A base-building routines
    # are called; all outputs are under the unique V5B root.
    a.mapping=v.cid_map();a.mapping_sha=hashlib.sha256(json.dumps(a.mapping,sort_keys=True).encode()).hexdigest()
    frozen=dict(code=a.code,v5a_manifest=sha(A5/'manifest.json'),v4d_freeze=sha(D4/'freeze.json'),
         v5a_status=sha(A5/'status.json'),v5a_inventory={u:sha(A5/'private/inference'/u/'private/target_inventory.json') for u in ('GO','SP')},
         fit=a.fit_groups,gate=a.gate_groups,cal=a.cal_groups,trees=a.trees,chunk=a.chunk,cache=str(a.cache),
         index_shards=a.index_shards,dev_only=True,no_production=True)
    with contextlib.ExitStack() as stack:
        for root,mode in [(a.output,'a'),(A5,'rb'),(D4,'rb')]:
            p=root/'.lock'
            if mode=='rb' and not p.exists():continue
            fd=stack.enter_context(p.open(mode));fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB if mode=='a' else fcntl.LOCK_SH|fcntl.LOCK_NB)
        mark=a.output/'manifest.json'
        if mark.exists():need(read(mark)==frozen,'V5B input/config changed, new snapshot required')
        else:atomic(mark,frozen)
        a.msha=sha(mark);fast.install()
        prev=read(a.output/'status.json') if (a.output/'status.json').exists() else {}
        phases=prev.get('phases',{})
        overall=a.deadline
        def status(state,active=None):
            atomic(a.output/'status.json',dict(status=state,active=active,phases=phases,
                  elapsed_minutes=round((time.monotonic()-a.start)/60,2),budget_minutes=a.budget_min,
                  production_assignments=0,independent_test_required=True,test_consumed=False,
                  notes='DEV_EXPOSED_ONLY; V5A unchanged; new SP inference staged only after exact replay'))
        # Both UFs receive the scientific experiments before the expensive
        # SP index. Unspent phase time is available to later phases.
        for name,uf,fn,limit in [('GO_LONG','GO',long_phase,a.go_long_min),('SP_LONG','SP',long_phase,a.sp_long_min),
            ('GO_INDEX','GO',index_phase,a.go_index_min),('SP_INDEX','SP',index_phase,a.budget_min)]:
            if a.index_only and fn==long_phase:
                if phases.get(name,{}).get('status')!='COMPLETE_DEV':phases[name]={'status':'REMOTE_DEV_DELEGATED'}
                continue
            report=phases.get(name,{})
            if report.get('status') in ('COMPLETE_DEV','BENCHMARK_PASS','LATE_STAGED'):continue
            a.deadline=min(overall,time.monotonic()+limit*60)
            if a.deadline<=time.monotonic():break
            phases[name]=report;report['status']='RUNNING'
            tm=time.monotonic();status('V5B_RUNNING',name);log('PHASE_START',name,'minutes',round((a.deadline-tm)/60,2))
            try:
                guard(a);fn(a,uf,report)
            except (Budget,t.BudgetStop) as ex:
                report.update(status='BUDGET_STOP',reason=str(ex));log('PHASE_BUDGET_STOP',name,str(ex))
            except Exception as ex:
                report.update(status='FAILED',error_type=type(ex).__name__);log('PHASE_FAILED',name,type(ex).__name__)
                traceback.print_exc()
            finally:
                report['minutes_this_run']=round((time.monotonic()-tm)/60,2)
                atomic(a.output/f'{uf}_{"long" if fn==long_phase else "indice"}_status.json',report)
                status('V5B_RUNNING');gc.collect()
            log('PHASE_END',name,report['status'])
        wanted=('GO_INDEX','SP_INDEX') if a.index_only else ('GO_LONG','SP_LONG','GO_INDEX','SP_INDEX')
        complete=all(phases.get(k,{}).get('status') in ('COMPLETE_DEV','BENCHMARK_PASS','LATE_STAGED') for k in wanted)
        v.verify(read(D4/'freeze.json')['block_stats'])
        prefix='V5B_INDEX_' if a.index_only else 'V5B_'
        status(prefix+('COMPLETE' if complete else 'PARTIAL'))
        log('V5B_FINAL', 'COMPLETE' if complete else 'PARTIAL',round((time.monotonic()-a.start)/60,2))

if __name__=='__main__':main()
