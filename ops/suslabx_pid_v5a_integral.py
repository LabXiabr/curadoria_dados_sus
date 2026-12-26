#!/usr/bin/env python3
"""V5A: integral native AM ledger + frozen, experimental GO/SP inference.
No source or SABEIS writes. No training, no labels in real inference. Native
rows are retained even outside the support of the historical PA model.
The output is private; only aggregated TSV/JSON are exportable.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='1'
import argparse, ast, contextlib, csv, fcntl, gc, hashlib, json, math, re, shutil, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT=Path('/dados/abertos/suslabx/state/identity')
V2=ROOT/'med_traj_v2_go_sp_20261213'
UFS=dict(zip('11 12 13 14 15 16 17 21 22 23 24 25 26 27 28 29 31 32 33 35 41 42 43 50 51 52 53'.split(),
             'RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split()))
RAW_PATTERN='[0-9âäÇüé'+chr(127)+'|{}~]{15}'
REF_PREFIX='sia:ap_cnspcn:raw:v1:'
UPIN='bff2b81f3ddf0fa7288d37592f73dbec41749b918f0abc017e544f8c30ceb879'
POLICIES={'GO':('BASELINE','HGB_LAT32__ADD__SCREEN','PC_LOCAL__ADD__PRATA99'),
          'SP':('HGB_FULL__VETO__VETO_50','ET_OPEN__ADD__SCREEN','ENS_RAW__ADD__PRATA99')}
def need(x,msg):
    if not x:raise RuntimeError(msg)
def log(*x):print(time.strftime('%Y-%m-%d %H:%M:%S'),*x,flush=True)
def q(x):return "'"+str(x).replace("'","''")+"'"
def pq(paths):return 'read_parquet(['+','.join(q(x) for x in paths)+'],hive_partitioning=false,union_by_name=true)'
def mi(x):return int(str(x)[:4])*12+int(str(x)[4:])-1
def ym(x):return f'{x//12:04d}{x%12+1:02d}'
def read(p):return json.loads(Path(p).read_text())
def sha(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for x in iter(lambda:f.read(1024*1024),b''):h.update(x)
    return h.hexdigest()
def atomic(p,obj):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    z=p.with_suffix(p.suffix+'.tmp');z.write_text(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n');os.replace(z,p)
def stat(p):
    p=Path(p);s=p.stat();return [str(p),s.st_size,s.st_mtime_ns]
def verify(stats):
    for x in stats:need(stat(x[0])==x,'changed input: '+str(x[0]))
def save_tsv(p,rows,fields=None):
    p=Path(p);z=p.with_suffix('.tmp')
    with z.open('w',newline='') as f:
        w=csv.DictWriter(f,fields or list(rows[0]) if rows else fields or ['status'],delimiter='\t')
        w.writeheader();w.writerows(rows)
    os.replace(z,p)
def rows(db,sql):
    cur=db.execute(sql);names=[x[0] for x in cur.description]
    return [dict(zip(names,x)) for x in cur.fetchall()]
def copy(db,p,sql):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700);z=p.with_suffix('.tmp.parquet')
    if z.exists():z.unlink()
    db.execute(f'COPY ({sql}) TO {q(z)} (FORMAT PARQUET,COMPRESSION ZSTD)').fetchall()
    os.replace(z,p)
def con(a,folder,memory=None):
    import duckdb
    folder.mkdir(parents=True,exist_ok=True,mode=0o700)
    db=duckdb.connect()
    for s in ("SET threads=1","SET preserve_insertion_order=false","SET memory_limit="+q(memory or a.memory),
              "SET temp_directory="+q(folder),"SET max_temp_directory_size='120GB'"):
        db.execute(s).fetchall()
    return db
def available():
    return int(next(v.split()[1] for v in Path('/proc/meminfo').read_text().splitlines() if v.startswith('MemAvailable:')))/1024**2
def expired(a):return time.monotonic()-a.start>=a.budget_min*60
def guard(a):
    return not expired(a) and available()>=a.min_free_gib
def checkpoint(path,fp,artifacts):
    atomic(path,dict(fingerprint=fp,files=[stat(p) for p in artifacts]))
def done(path,fp):
    if not path.exists():return False
    x=read(path);need(x['fingerprint']==fp,'checkpoint mismatch '+str(path));verify(x['files']);return True
def source():
    cfg=read(V2/'manifest.json')['config'];root=Path(cfg['root']).resolve()
    need(root.is_dir(),'V2 source root inaccessible')
    return cfg,root
def inventory(root,lo,hi):
    # Exact physical files, independent of the processed SABEIS PID.
    out=defaultdict(list);seen=set()
    for f in sorted((root/'AM' if (root/'AM').is_dir() else root).rglob('*.parquet')):
        rel=f.relative_to(root)
        if rel.parts[0].upper()!='AM':continue
        d=dict(x.split('=',1) for x in rel.parts[:-1] if '=' in x)
        uf=d.get('uf','').upper();c=d.get('competencia','')
        if uf not in UFS.values() or not re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',c):continue
        if not lo<=c<=hi:continue
        k=(uf,c,f.name.lower());need(k not in seen,'duplicate AM physical file '+str(k));seen.add(k)
        need(f.resolve().is_relative_to(root),'outside source root')
        out[uf,c].append(stat(f.resolve()))
    return dict(out)
def native(db,files,root,full=True):
    fields=('ap_cnspcn','ap_autoriz','ap_cmp','ap_gestao','ap_cidpri','ap_sexo') if full else ('ap_cnspcn',)
    parts=[]
    for f,_,_ in files:
        rel=pq([f]);cols={x[0].lower() for x in db.execute('DESCRIBE SELECT * FROM '+rel).fetchall()}
        need('ap_cnspcn' in cols,'CNSPCN field unavailable '+str(f))
        src=f"read_parquet({q(f)},hive_partitioning=false,file_row_number=true)"
        col=[(f'trim(cast({k} AS VARCHAR))' if k in cols else 'NULL::VARCHAR')+' AS '+k for k in fields]
        if full:col += [q(str(Path(f).relative_to(root)))+' AS source_file','file_row_number::BIGINT AS source_row']
        parts.append('SELECT '+','.join(col)+' FROM '+src)
    return ' UNION ALL '.join(parts)
def absent(col='raw'):
    return f"({col} IS NULL OR {col}='' OR regexp_full_match({col},'0+'))"
def valid(col='raw'):
    return f"coalesce(regexp_full_match({col},{q(RAW_PATTERN)}) AND length(replace({col},left({col},1),''))>0 AND left({col},2)<>'99',false)"
def rank_task(a,root,uf,comp,files):
    fold=a.output/'inventory'/uf/comp;fold.mkdir(parents=True,exist_ok=True,mode=0o700)
    dest=fold/'counts.json';fp=dict(code=a.code,files=files)
    if dest.exists():
        rr=read(dest);need(rr['fingerprint']==fp,'inventory changed');verify(files);return rr['counts']
    verify(files)
    db=con(a,fold/'spill',a.light_memory)
    try:
        r=rows(db,f"""SELECT count(*)::BIGINT AS registros,count(*) FILTER(WHERE raw IS NULL)::BIGINT AS nulo,
          count(*) FILTER(WHERE raw='')::BIGINT AS vazio,count(*) FILTER(WHERE regexp_full_match(raw,'0+'))::BIGINT AS zeros,
          count(*) FILTER(WHERE {absent()})::BIGINT AS ausente,count(*) FILTER(WHERE {valid()})::BIGINT AS formato_v2,
          count(*) FILTER(WHERE NOT {absent()} AND NOT {valid()})::BIGINT AS outros
          FROM (SELECT ap_cnspcn raw FROM ({native(db,files,root,False)}))""")[0]
    finally:db.close()
    need(r['ausente']+r['formato_v2']+r['outros']==r['registros'],'inventory count')
    r.update(uf=uf,competencia=comp,arquivos=len(files),bytes=sum(x[1] for x in files),status='DONE')
    verify(files);atomic(dest,dict(fingerprint=fp,counts=r));return r
def queue(a,tasks,fn):
    # Bound parallelism at task grain; never start fresh blocks below headroom.
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        for i in range(0,len(tasks),a.workers):
            if not guard(a):break
            group=tasks[i:i+a.workers]
            for result in ex.map(lambda t:fn(*t),group):yield result
def national(a,root,inv):
    tasks=[(u,c,files) for (u,c),files in sorted(inv.items(),key=lambda x:(-int(x[0][1]),x[0][0])) if c>=a.inventory_from]
    for r in queue(a,tasks,lambda u,c,f:rank_task(a,root,u,c,f)):
        log('INVENTORY',r['uf'],r['competencia'],r['ausente'],r['registros'])
    out=[]
    # Includes unscanned partitions and missing files, never silently zero.
    for m in range(mi(a.inventory_from),mi(a.end)+1):
        c=ym(m)
        for u in sorted(UFS.values()):
            p=a.output/'inventory'/u/c/'counts.json'
            if p.exists():out.append(read(p)['counts'])
            else:out.append(dict(uf=u,competencia=c,arquivos=len(inv.get((u,c),[])),bytes=None,registros=None,nulo=None,vazio=None,zeros=None,ausente=None,formato_v2=None,outros=None,status='PENDING' if (u,c) in inv else 'NO_SOURCE'))
    save_tsv(a.output/'cnspcn_uf_comp.tsv',out)
    totals=[]
    for u in sorted(UFS.values()):
        for ano in sorted({x['competencia'][:4] for x in out}):
            rs=[x for x in out if x['uf']==u and x['competencia'].startswith(ano)];ok=[x for x in rs if x['status']=='DONE']
            n=sum(x['registros'] for x in ok);m=sum(x['ausente'] for x in ok)
            totals.append(dict(uf=u,ano=ano,meses_lidos=len(ok),meses_esperados=len(rs),
                meses_sem_fonte=sum(x['status']=='NO_SOURCE' for x in rs),meses_pendentes=sum(x['status']=='PENDING' for x in rs),
                registros=n,ausentes=m,pct_ausentes=round(100*m/n,5) if n else None,
                formato_v2=sum(x['formato_v2'] for x in ok),outros=sum(x['outros'] for x in ok),bytes=sum(x['bytes'] for x in ok)))
    totals.sort(key=lambda x:(-int(x['ano']),-x['ausentes'],x['uf']));save_tsv(a.output/'ranking_uf.tsv',totals)
    atomic(a.output/'inventory_status.json',dict(status='COMPLETE' if all(x['status']!='PENDING' for x in out) else 'PARTIAL',
        scanned=sum(x['status']=='DONE' for x in out),missing=sum(x['status']=='NO_SOURCE' for x in out),planned=len(tasks),
        scope='AM physical source, not SABEIS',source_root=str(root),competencia_ini=a.inventory_from,competencia_fim=a.end))
def cid_map():
    mod=Path(__file__).with_name('suslabx_pid_v4o_pcdt.py')
    node=next(n for n in ast.parse(mod.read_text()).body if isinstance(n,ast.Assign) and any(isinstance(k,ast.Name) and k.id=='CID_MAP' for k in n.targets))
    return ast.literal_eval(node.value)
def base_task(a,root,uf,comp,files,monthly=None):
    # Row-level map retains invalid CNS as unresolved (never overwrites it).
    fold=a.output/'private'/'base'/uf/comp;fold.mkdir(parents=True,exist_ok=True,mode=0o700)
    out=fold/'rows.parquet';mark=fold/'done.json';mp=stat(monthly) if monthly else None
    fp=dict(code=a.code,sources=files,monthly=mp,pcdt=a.mapping_sha)
    if done(mark,fp):return out
    verify(files);db=con(a,fold/'spill',a.light_memory)
    try:
        db.execute('CREATE TEMP TABLE pcdt(cid VARCHAR,pcdt VARCHAR)').fetchall()
        db.executemany('INSERT INTO pcdt VALUES (?,?)',list(a.mapping.items())).fetchall()
        db.execute(f"""CREATE TEMP VIEW raw0 AS SELECT source_file,source_row,
          sha256('am:row:v5a:'||source_file||':'||source_row::VARCHAR) row_id,
          ap_cnspcn raw,ap_autoriz auth,ap_cmp cmp,
          CASE WHEN regexp_full_match(ap_gestao,'[0-9]{{6,7}}') THEN left(ap_gestao,2) END gestor,
          upper(replace(ap_cidpri,'.','')) cid,upper(ap_sexo) sx
          FROM ({native(db,files,root)})""").fetchall()
        # Only exact administrative UF + authorization + competence. Source UF
        # remains a separate field. Nonempty distinct invalid values veto recovery.
        db.execute(f"""CREATE TEMP TABLE n AS SELECT *,
            {absent()} AS ausente,{valid()} AS ref_ok,
            CASE WHEN {valid()} THEN sha256({q(REF_PREFIX)}||raw) END orig_ref,
            coalesce(regexp_full_match(auth,'[0-9]{{1,15}}') AND regexp_matches(auth,'[1-9]') AND gestor IN ({','.join(q(k) for k in UFS)}) AND cmp={q(comp)},false) key_ok
            FROM raw0""").fetchall()
        db.execute(f"""CREATE TEMP TABLE gr AS SELECT gestor,auth,cmp,count(*) n,
            count(DISTINCT raw) FILTER(WHERE NOT ausente) nr,
            min(orig_ref) ref, count(DISTINCT sx) FILTER(WHERE sx IN ('M','F','1','2')) sexes,
            bool_and(ausente) all_missing
            FROM n WHERE key_ok GROUP BY gestor,auth,cmp""").fetchall()
        if monthly:
            db.execute(f"""CREATE TEMP VIEW mo AS SELECT auth,m,cm_first,cm_last,ref_min,ref_max,exact_ref,conflict,n_am FROM {pq([monthly])}""").fetchall()
        else:db.execute('CREATE TEMP TABLE mo(auth VARCHAR,m INTEGER,cm_first INTEGER,cm_last INTEGER,ref_min VARCHAR,ref_max VARCHAR,exact_ref VARCHAR,conflict BOOLEAN,n_am BIGINT)').fetchall()
        # Native-only C is exact; additionally require no PA/APAC contradiction
        # where a V2 monthly association exists. Missing/invalid are distinct.
        code=next(k for k,v in UFS.items() if v==uf)
        db.execute(f"""CREATE TEMP VIEW assign AS SELECT n.*,coalesce(p.pcdt,'OUTRO') pcdt,
           g.n auth_n,g.nr auth_raw_values,g.sexes auth_sexes,
           CASE WHEN n.ref_ok THEN n.orig_ref
                WHEN n.ausente AND n.key_ok AND g.nr=1 AND g.ref IS NOT NULL AND g.sexes<=1
                  AND (m.auth IS NULL OR (NOT coalesce(m.conflict,true) AND (m.ref_min IS NULL OR (m.ref_min=g.ref AND m.ref_max=g.ref)))) THEN g.ref END ref_admin,
           CASE WHEN n.key_ok AND n.gestor={q(code)} THEN sha256({q(uf+':')}||n.auth) END eid,
           coalesce(n.key_ok AND n.gestor={q(code)} AND g.all_missing AND g.sexes<=1
             AND m.m={mi(comp)} AND m.cm_first=m.m AND m.cm_last=m.m
             AND m.ref_min IS NULL AND NOT m.conflict AND m.n_am=g.n,false) pa_ok
           FROM n LEFT JOIN gr g ON n.key_ok AND n.gestor=g.gestor AND n.auth=g.auth AND n.cmp=g.cmp
           LEFT JOIN mo m ON n.auth=m.auth AND n.gestor={q(code)}
           LEFT JOIN pcdt p ON n.cid=p.cid""").fetchall()
        copy(db,out,f"""SELECT {q(uf)} uf,{q(comp)} competencia,source_file,source_row,row_id,pcdt,gestor,cmp competencia_registro,
            eid,pa_ok,ausente,ref_ok,
            CASE WHEN ref_ok THEN 'ORIGINAL' WHEN ref_admin IS NOT NULL THEN 'C'
                 WHEN key_ok AND auth_n>1 AND auth_raw_values=0 AND auth_sexes<=1 THEN 'S' ELSE 'U' END classe_base,
            CASE WHEN ref_admin IS NOT NULL THEN 'R_'||ref_admin
                 WHEN key_ok AND auth_n>1 AND auth_raw_values=0 AND auth_sexes<=1 THEN 'S_'||sha256('v5a:episodio:'||gestor||':'||auth||':'||cmp)
                 ELSE 'U_'||row_id END pid_base,
            CASE WHEN ref_ok THEN 'ORIGINAL_FORMATO_V2_NAO_HOMOLOGADO' WHEN ref_admin IS NOT NULL THEN 'AUTH_UF_CMP_EXACT'
                 WHEN NOT ausente THEN 'FORMATO_OU_LEGADO_REVISAR'
                 WHEN key_ok AND auth_raw_values>0 THEN 'AUTH_CONFLITO_OU_FORMATO'
                 WHEN pa_ok THEN 'V4_PA_COMPATIVEL' WHEN NOT key_ok THEN 'CHAVE_INSUFICIENTE'
                 ELSE 'SEM_MODELO_COMPATIVEL' END motivo_base
            FROM assign""")
        n=db.execute('SELECT count(*) FROM raw0').fetchone()[0]
        x,y,z=db.execute(f'SELECT count(*),count(DISTINCT row_id),count(pid_base) FROM {pq([out])}').fetchone()
        need(n==x==y==z,'native row reconciliation')
    finally:db.close()
    verify(files);checkpoint(mark,fp,[out]);log('BASE_DONE',uf,comp,n);return out
def verify_source(cfg,root,inv,uf):
    # Match ALL pinned native AM partitions from the V2 model era; do not
    # apply a V4 model on a later, revised physical snapshot.
    exp=defaultdict(list)
    for sub,u,c,rel,n,t in cfg['inputs']:
        if sub=='AM' and u==uf:exp[str(c)].append([str((root/rel).resolve()),n,t])
    for c,fs in exp.items():need(sorted(inv.get((uf,c),[]))==sorted(fs),'V2 AM snapshot differs '+uf+'/'+c)
    return exp
def qc(a,uf,inv):
    base=a.output/'private'/'base'/uf;final=a.output/'private'/'final'/uf
    records=[]
    for mm in range(mi('200801'),mi(a.end)+1):
        c=ym(mm);files=inv.get((uf,c),[])
        p=base/c/'rows.parquet';f=final/c/'rows.parquet'
        records.append(dict(uf=uf,competencia=c,arquivos=len(files),base='DONE' if (p.parent/'done.json').exists() else 'PENDING' if files else 'NO_SOURCE',
             experimental='DONE' if (f.parent/'done.json').exists() else 'PENDING' if files else 'NO_SOURCE'))
    save_tsv(a.output/f'{uf}_competencias.tsv',records)
    paths=[p for p in sorted(base.glob('*/rows.parquet')) if (p.parent/'done.json').exists()]
    fs=[p for p in sorted(final.glob('*/rows.parquet')) if (p.parent/'done.json').exists()]
    db=con(a,a.output/'spill'/('qc_'+uf),a.light_memory)
    try:
        counts={}
        for name,pp,pid,cl in [('base',paths,'pid_base','classe_base'),('experimental',fs,'pid_experimental','classe_experimental')]:
            pc=[];mes=[]
            for p in pp:
                mark=p.parent/'qc.json';fingerprint=dict(source=stat(p),version=a.code)
                if mark.exists():
                    cached=read(mark);need(cached['fingerprint']==fingerprint,'QC checkpoint mismatch')
                else:
                    sql=f"""SELECT uf,competencia,pcdt,{cl} classe,count(*)::BIGINT registros,
                        count(*) FILTER(WHERE ausente)::BIGINT ausentes,count(*) FILTER(WHERE ref_ok)::BIGINT originais,
                        count(DISTINCT {pid})::BIGINT pids_distintos_na_celula FROM {pq([p])} GROUP BY ALL ORDER BY 1,2,3,4"""
                    r1=rows(db,sql)
                    r2=rows(db,f"""SELECT uf,competencia,{cl} classe,count(*)::BIGINT registros,
                        count(*) FILTER(WHERE ausente)::BIGINT ausentes,count(DISTINCT {pid})::BIGINT pids_distintos_no_mes
                        FROM {pq([p])} GROUP BY ALL ORDER BY 1,2,3""")
                    need(sum(r['registros'] for r in r1)==sum(r['registros'] for r in r2),'QC reconciliation')
                    cached=dict(fingerprint=fingerprint,pcdt=r1,mensal=r2)
                    atomic(mark,cached)
                pc.extend(cached['pcdt']);mes.extend(cached['mensal'])
            counts[name]=sum(r['registros'] for r in mes)
            save_tsv(a.output/f'{uf}_{name}_pcdt.tsv',pc)
            save_tsv(a.output/f'{uf}_{name}_mensal.tsv',mes)
        summary=dict(uf=uf,competencias_fonte=sum(x['arquivos']>0 for x in records),competencias_sem_fonte=sum(x['arquivos']==0 for x in records),competencias_base=len(paths),competencias_final=len(fs),
            registros_base=counts['base'],registros_final=counts['experimental'],production_assignments=0,independent_test_required=True,precision_real=None)
    finally:db.close()
    return summary
def configure_model(a,uf):
    import suslabx_pid_v4u_consolidacao as u
    need(sha(u.__file__)==UPIN,'V4U code hash')
    u.legacy()
    c=SimpleNamespace(**vars(a))
    c.uf=uf;c.mode=uf;c.output=a.output/'private'/'inference'/uf
    c.sp_pilot=ROOT/'pid_v4m_piloto_20261224';c.v4q=ROOT/'pid_v4q_go_20261224'
    c.v4qsp=ROOT/'pid_v4q_sp_20261224';c.v4r=ROOT/'pid_v4r_go_20261224'
    c.sroot=ROOT/f'pid_v4s_{uf.lower()}_20261225';c.troot=ROOT/f'pid_v4t_{uf.lower()}_20261225';c.tp=c.troot/'private'
    c.uroot=ROOT/f'pid_v4u_{uf.lower()}_20261226'
    u.q.init(c);c.start=a.start
    if uf=='GO':c.budget_min=min(a.budget_min,(time.monotonic()-a.start)/60+a.go_min)
    c.tsha=sha(c.troot/'manifest.json');c.ssha=sha(c.sroot/'manifest.json')
    um=read(c.uroot/'manifest.json')
    need(um['code']==UPIN and um['uf']==uf and read(c.uroot/'status.json')['status']=='V4U_COMPLETE','V4U incomplete')
    need(read(c.troot/'status.json')['status']=='V4T_COMPLETE','V4T incomplete')
    need(read(c.troot/'manifest.json')['code']==u.T_PIN,'V4T pin')
    expected={'GO':'1276f9c293b15abf4fe762fb6a2312caf5495010c963497b2783bda2cdd720cb',
              'SP':'88c5aceca83fc7251bf1858e9071a84faf2137464c4ec2f352cc9066851093d0'}[uf]
    need(sha(c.uroot/'politicas.json')==expected,'V4U selectors changed')
    pols={x['id']:x for x in read(c.uroot/'politicas.json')['policies']}
    selected=[pols[x] for x in POLICIES[uf]]
    import pandas as pd
    val=pd.read_csv(c.uroot/'metricas.tsv',sep='\t')
    val=val[val.policy_id.isin(POLICIES[uf])].copy()
    val['evidence']='V4U_DEV_EXPOSED_NOT_HOMOLOGATED'
    val.to_csv(a.output/f'{uf}_validacao_v4u.tsv',sep='\t',index=False)
    val=pd.read_csv(c.uroot/'pcdt.tsv',sep='\t')
    val=val[val.policy_id.isin(POLICIES[uf])].copy()
    val['evidence']='V4U_DEV_EXPOSED_NOT_HOMOLOGATED'
    val.to_csv(a.output/f'{uf}_validacao_v4u_pcdt.tsv',sep='\t',index=False)
    upol=read(c.uroot/'private'/'policies.json')
    need(upol['manifest']==sha(c.uroot/'manifest.json') and upol['policies']==read(c.uroot/'politicas.json')['policies'],'policy checkpoint')
    cfg=read(c.v3/'manifest.json')['config'];c.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    plans={z:dict(cfg['plans'][z+'_'+uf],split='CAL') for z in u.s.Z}
    held=c.uroot/'private'/'held90.parquet';need(held.is_file(),'missing reserve filter')
    # Never fit/retune; verify complete frozen upstream models.
    if uf=='GO':
        qm,qs,fr,fs=u.r.verify_frozen(c);c.frequency=qm['frequency'];c.cap=qm['cap'];c.recent=qm['recent']
        frozen=dict(go_policy_hash=fs);pol=idx=svd=None;u.s.sidecars_go(c)
    else:
        pol,idx,frozen=u.s.verify_sp(c);fr=None;svd=u.m.load(c,'g','svd.joblib')
        dst=c.p/'svd.joblib';src=u.m.model_path(c,'g','svd.joblib')
        if not dst.exists():shutil.copyfile(src,dst)
        need(sha(dst)==sha(src),'SVD changed')
    need(json.loads(json.dumps(frozen))==um['frozen'],'V4U frozen parent mismatch')
    # Limit markers to policies actually selected; U stacks are not refitted.
    names=set(x['experiment'] for x in selected)-{'BASELINE','ENS_RAW'}
    if any(x['experiment']=='ENS_RAW' for x in selected):names.update(('HGB_PC','ET_PC','RF_PC'))
    hashes={}
    for x in sorted(names):
        fp=c.tp/'models'/f'{x}_model.json';hashes[str(fp)]=sha(fp)
        need(um['parent_hashes'][str(fp)]==hashes[str(fp)],'T parent model changed')
    sources=[u.b.checked(c.v2,x) for pl in plans.values() for ps in u.d.paths(c,pl) for x in ps]
    fp=dict(code=a.code,uf=uf,base_manifest=a.msha,plans=plans,policies=selected,
            frozen=frozen,held=stat(held),policy_manifest=sha(c.uroot/'manifest.json'),model_markers=hashes,
            sources=list({x[0]:x for x in sources}.values()),chunk=a.chunk)
    u.q.set_manifest(c,fp)
    return c,u,plans,held,fr,pol,idx,svd,selected,fp
def prepare_targets(a,c,u,plans,basepaths,fp):
    """A profile is eligible only if ALL native rows for the authorization
    are missing, exactly mapped to the V2 monthly PA grain, and the complete
    episode lies in the corresponding model window. No sampled/labelled rows."""
    marker=c.p/'target_inventory.json'
    fingerprint=dict(manifest=c.msha,base=[stat(p) for p in basepaths])
    if marker.exists():
        v=read(marker);need(v['fingerprint']==fingerprint,'target inventory changed');verify(v['artifacts']);return v
    db=con(a,c.output/'spill_targets',a.memory)
    try:
        db.execute(f"""CREATE TEMP TABLE eligible AS SELECT eid,min(competencia) comp0,max(competencia) comp1,
              count(*)::BIGINT n_native FROM {pq(basepaths)} WHERE eid IS NOT NULL GROUP BY eid
              HAVING bool_and(ausente AND pa_ok)""").fetchall()
        # Profiles are from pre-existing caches; create label-free real target
        # files. Their "ref" below is only an impossible sentinel required by
        # the DEV inference APIs. It can never be a candidate/anchor token.
        profilepaths=[];specs=[];targets=[];arts=[]
        for name,pl in plans.items():
            if not guard(c):return None
            aps,tps,aa,ta=u.d.paths(c,pl)
            pp=c.p/f'profiles_{name}.parquet'
            cm0=f"try_cast(substr(e.comp0,1,4) AS INTEGER)*12+try_cast(substr(e.comp0,5,2) AS INTEGER)-1"
            cm1=cm0.replace('comp0','comp1')
            copy(db,pp,f"""SELECT t.* REPLACE ('UNLABELLED_V5A:'||t.eid AS ref)
                FROM {pq(tps)} t JOIN eligible e USING(eid)
                WHERE t.estado='SEM_REFERENCIA' AND t.ref IS NULL AND t.rmin IS NULL AND t.rmax IS NULL
                AND NOT t.conflict AND t.m0={cm0} AND t.m1={cm1} AND t.n_am=e.n_native""")
            z=db.execute(f'SELECT count(*),count(DISTINCT eid) FROM {pq([pp])}').fetchone();n=z[0]
            need(z[0]==z[1],'profile duplicate')
            profilepaths.append(pp);arts.append(pp);targets.append(dict(uf=c.uf,scenario=name,eligible=n))
            log('TARGETS',c.uf,name,n)
            if not n:continue
            db.execute(f"""CREATE OR REPLACE TEMP TABLE numbered AS SELECT eid,ref,
                  row_number() OVER(ORDER BY m0 DESC,eid) rn FROM {pq([pp])}""").fetchall()
            for i in range(0,n,a.chunk):
                folder=c.p/'samples';folder.mkdir(exist_ok=True,mode=0o700)
                nm=f'{name}_M{i//a.chunk:04d}';sp=folder/(nm+'.parquet')
                copy(db,sp,f'SELECT eid,ref FROM numbered WHERE rn>{i} AND rn<={i+a.chunk}')
                arts.append(sp);specs.append(dict(name=nm,scenario=name,path=str(sp),groups=min(a.chunk,n-i),profile=str(pp)))
        elig=c.p/'eligible.parquet'
        copy(db,elig,' UNION ALL '.join(f'SELECT eid,{q(x["scenario"])} scenario FROM {pq([p])}' for x,p in zip(targets,profilepaths)))
        n,m=db.execute(f'SELECT count(*),count(DISTINCT eid) FROM {pq([elig])}').fetchone();need(n==m,'duplicate eligible across windows')
        arts.append(elig)
        verify(fingerprint['base']);v=dict(fingerprint=fingerprint,artifacts=[stat(x) for x in arts],samples=specs,targets=targets,
                                           eligible=n,profiles=[str(x) for x in profilepaths])
        atomic(marker,v);save_tsv(a.output/f'{c.uf}_elegibilidade.tsv',targets)
        return v
    finally:db.close()
def infer_block(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols):
    import numpy as np
    import pandas as pd
    root=c.p/'blocks'/sp['name'];root.mkdir(parents=True,exist_ok=True,mode=0o700)
    result=root/'predictions.parquet';mark=root/'prediction.json'
    fp=dict(manifest=c.msha,profile=stat(sp['profile']),sample=stat(sp['path']),policies=pols)
    if done(mark,fp):return result
    u.t.budget(c);prof=Path(sp['profile']);original_paths=u.d.paths;original_check=u.b.checked
    orig=original_paths(c,pl);ps=stat(prof)
    def paths(ctx,p):return orig[0],[prof],orig[2],orig[3]
    def checked(run,p):
        if Path(p)==prof:need(stat(prof)==ps,'profile changed');return ps
        return original_check(run,p)
    def profile_paths(ctx,p):return orig[0],[prof]
    with patch.object(u.d,'paths',side_effect=paths),patch.object(u.b,'checked',side_effect=checked),patch.object(u.f,'profile_paths',side_effect=profile_paths):
        # Materialize and validate the exact candidate grain before calling
        # existing rankers. Zero candidates is a legitimate rejection.
        block=u.g.pair_block(c,pl,Path(sp['path']),held,root/'v3',root/'v4',side,sp['groups'],True)
        db=u.g.connect(c,c.output/'spill')
        try:
            nc=db.execute(f'SELECT count(*) FROM {pq([block[0]])}').fetchone()[0]
            need(db.execute(f"SELECT count(*) FROM {pq([block[0]])} WHERE NOT regexp_full_match(ref,'[0-9a-f]{{64}}') OR {u.g.bucket('ref')}>=90").fetchone()[0]==0,'candidate reference/reserve contamination')
            seed=db.execute(f'SELECT eid FROM {pq([sp["path"]])} ORDER BY eid').fetchdf()
        finally:db.close()
        if nc:
            D=u.go_data(c,root,sp,fr,pl,held,side,False) if c.uf=='GO' else u.sp_data(c,root,sp,chain,idx,svd,pl,held,side,False)
            need(len(D['t'])==sp['groups'] and D['t'].eid.is_unique and not D['t'].known.any()
                 and D['t'].truth.str.startswith('UNLABELLED_V5A:').all(),'real inference/label contract')
            bm,br,bc,bv=D['baseline'];need(not np.any(bc) and not D['c'].good.any(),'label unexpectedly matched')
            out=pd.DataFrame({'eid':D['t'].eid,'with_candidate':False,'conflict':bv})
            out.loc[D['c'].ep.unique(),'with_candidate']=True
            scores={}
            names=set(x['experiment'] for x in pols)-{'BASELINE','ENS_RAW'}
            if any(x['experiment']=='ENS_RAW' for x in pols):names.update(('HGB_PC','ET_PC','RF_PC'))
            if len(D['c']):
                for name in sorted(names):
                    u.t.budget(c)
                    obj=u.read_parent(c,c.tp/'models'/f'{name}_model.joblib');need(obj is not None,'frozen expert missing')
                    X,_=u.t.feature_matrix(D,u.SPEC[name][1]);scores[name]=u.t.predict(c,obj,D,X,np.arange(len(X)))
                    del X,obj;gc.collect()
                if 'ENS_RAW' in {x['experiment'] for x in pols}:scores['ENS_RAW']=np.mean([scores[x] for x in ('HGB_PC','ET_PC','RF_PC')],axis=0)
            for k,pp in zip(('m','screen','prata'),pols):
                if pp['policy'] is None:mask=bm;ref=br;score=np.full(len(out),np.nan);margin=score.copy()
                elif not len(D['c']):
                    mask=bm if pp['policy']['mode']=='ADD' else np.zeros(len(out),bool);ref=br if pp['policy']['mode']=='ADD' else np.full(len(out),None,object);score=np.full(len(out),np.nan);margin=score.copy()
                else:
                    ch=u.t.choose_episode(D['t'],scores[pp['experiment']],D['c'])
                    mask,_=u.t.policy_mask(D,ch,pp['policy'])
                    ref=np.where(bm,br,ch['ref']) if pp['policy']['mode']=='ADD' else br if pp['policy']['mode']=='VETO' else ch['ref']
                    score=np.where(u.t.same_ref(ref,ch['ref']),ch['score'],np.nan)
                    margin=np.where(u.t.same_ref(ref,ch['ref']),ch['margin'],np.nan)
                mask=np.asarray(mask,bool)&~bv
                out[k+'_ref']=pd.Series(ref).where(mask,None)
                out[k+'_score']=pd.Series(score).where(mask,np.nan)
                out[k+'_margin']=pd.Series(margin).where(mask,np.nan)
            del D,scores;gc.collect()
        else:
            out=seed.copy();out['with_candidate']=False;out['conflict']=False
            for k in ('m','screen','prata'):out[k+'_ref']=None;out[k+'_score']=np.nan;out[k+'_margin']=np.nan
        need(len(out)==len(seed) and set(out.eid)==set(seed.eid),'prediction population mismatch')
        db=con(a,root/'spill_out',a.light_memory)
        try:
            db.register('pred',out)
            copy(db,result,'SELECT eid,with_candidate,conflict,'+','.join(f'cast({k}_ref AS VARCHAR) {k}_ref,{k}_score,{k}_margin' for k in ('m','screen','prata'))+' FROM pred')
        finally:db.close()
    checkpoint(mark,fp,[result]);log('SCORE_DONE',c.uf,sp['name'],len(out));return result
def predictions(c,iv):
    pp=[]
    if not iv:return pp
    for sp in iv['samples']:
        folder=c.p/'blocks'/sp['name'];p=folder/'predictions.parquet';m=folder/'prediction.json'
        if m.exists():
            v=read(m);need(v['fingerprint']['manifest']==c.msha,'prediction provenance');verify(v['files']);pp.append(p)
    return pp
def cluster(a,c,u,iv,pred):
    # Complete, bounded clinical cells; never group a truncated/subsampled cell.
    # GO: experimental G. SP: preserve G as diagnostic only, not consolidated.
    fp=dict(manifest=c.msha,pred=[stat(p) for p in pred],profiles=iv['profiles'])
    out=c.p/'clusters.parquet';mark=c.p/'clusters.json'
    if done(mark,fp):return out
    if not pred or not guard(c):return None
    db=con(a,c.output/'spill_cluster',a.memory)
    totals=0;dense=0;assigned=0
    try:
        db.execute(f"""CREATE TEMP TABLE ep AS SELECT e.eid,e.sx,e.m0,e.m1,e.blo,e.bhi,e.meds,e.cids,e.regimens,e.muns,e.cneses,
             e.muns[1] mun,e.cneses[1] cnes FROM {pq(iv['profiles'])} e
             JOIN {pq(pred)} p USING(eid) WHERE p.m_ref IS NULL AND NOT p.conflict
             AND e.sx IN (1,2) AND len(e.muns)=1 AND len(e.cneses)=1 AND e.blo IS NOT NULL AND e.bhi IS NOT NULL AND e.blo<=e.bhi""").fetchall()
        db.execute('CREATE TEMP TABLE gmap(eid VARCHAR,gpid VARCHAR)').fetchall()
        db.execute('CREATE TEMP TABLE cells AS SELECT sx,mun,cnes,count(*) n FROM ep GROUP BY ALL').fetchall()
        totals,dense=db.execute('SELECT coalesce(sum(n),0),coalesce(sum(n) FILTER(WHERE n>25000),0) FROM cells').fetchone()
        db.execute('CREATE TEMP TABLE ordered AS SELECT e.*,hash(e.sx,e.mun,e.cnes)%256 shard FROM ep e JOIN cells c USING(sx,mun,cnes) WHERE c.n BETWEEN 2 AND 25000 ORDER BY shard,sx,mun,cnes,m0,m1,eid').fetchall()
        db.execute('DROP TABLE ep').fetchall()
        from itertools import groupby
        for shard in range(256):
            if not guard(c):return None
            cur=db.execute('SELECT * FROM ordered WHERE shard=? ORDER BY sx,mun,cnes,m0,m1,eid',[shard])
            names=[x[0] for x in cur.description]; batch=[dict(zip(names,x)) for x in cur.fetchall()]
            data=[]
            for _,members in groupby(batch,key=lambda x:(x['sx'],x['mun'],x['cnes'])):
                rr=list(members);cs=u.t.cluster_diagnostic(rr,True)
                for cl in cs:
                    if len(cl)<2:continue
                    ids=sorted(rr[i]['eid'] for i in cl)
                    gid='G_'+hashlib.sha256(('v5a:strict:'+':'.join(ids)).encode()).hexdigest()
                    data.extend((eid,gid) for eid in ids)
            if data:
                import pandas as pd
                db.register('g_batch',pd.DataFrame(data,columns=['eid','gpid']))
                db.execute('INSERT INTO gmap SELECT * FROM g_batch').fetchall()
                db.unregister('g_batch');assigned+=len(data)
            del batch,data

        copy(db,out,'SELECT * FROM gmap')
        n,m=db.execute('SELECT count(*),count(DISTINCT eid) FROM gmap').fetchone();need(n==m==assigned,'cluster grain')
    finally:db.close()
    checkpoint(mark,fp,[out])
    atomic(a.output/f'{c.uf}_trajetorias.json',dict(eligible_cells_episodes=totals,dense_excluded=dense,clustered_episodes=assigned,
        rule='strict V4T complete-link; 1 month gap; no M; no conflicts',validation='EXPERIMENTAL' if c.uf=='GO' else 'DIAGNOSTIC_ONLY'))
    return out
def finalize(a,c,iv,pred,cl,basepaths):
    """Full partition-level ledger; pending scores never look like rejection.
    The immutable base remains available if time runs out."""
    uf=c.uf;root=a.output/'private'/'final'/uf
    pp=pq(pred) if pred else """(SELECT NULL::VARCHAR eid,false with_candidate,false conflict,
        NULL::VARCHAR m_ref,NULL::DOUBLE m_score,NULL::DOUBLE m_margin,NULL::VARCHAR screen_ref,NULL::DOUBLE screen_score,NULL::DOUBLE screen_margin,
        NULL::VARCHAR prata_ref,NULL::DOUBLE prata_score,NULL::DOUBLE prata_margin WHERE false)"""
    ee=pq([c.p/'eligible.parquet'])
    gg=pq([cl]) if cl else '(SELECT NULL::VARCHAR eid,NULL::VARCHAR gpid WHERE false)'
    # Only finalized partitions whose eligible eids all completed are written.
    # Other partitions keep their conservative full ledger and explicit pending.
    db=con(a,c.output/'spill_final',a.light_memory)
    try:
        db.execute(f'CREATE TEMP VIEW ep AS SELECT * FROM {ee}').fetchall()
        db.execute(f'CREATE TEMP VIEW pred AS SELECT * FROM {pp}').fetchall()
        db.execute(f'CREATE TEMP VIEW gmap AS SELECT * FROM {gg}').fetchall()
        n,m=db.execute('SELECT count(*),count(DISTINCT eid) FROM pred').fetchone();need(n==m,'prediction duplicate')
        need(db.execute('SELECT count(*) FROM pred ANTI JOIN ep USING(eid)').fetchone()[0]==0,'prediction outside eligible')
        for p in sorted(basepaths,reverse=True):
            if not guard(c):break
            comp=p.parent.name;dest=root/comp/'rows.parquet';mark=dest.parent/'done.json'
            fp=dict(manifest=c.msha,base=stat(p),elig=stat(c.p/'eligible.parquet'),cluster=stat(cl) if cl else None)
            if mark.exists():
                # Final only when all eligible for partition are scored and G
                # phase is closed. Never rewrite earlier immutable partitions.
                need(done(mark,fp),'final checkpoint');continue
            missing=db.execute(f"""SELECT count(*) FROM {pq([p])} b JOIN ep e USING(eid) ANTI JOIN pred pr USING(eid)""").fetchone()[0]
            if missing:continue
            if cl is None and db.execute(f'SELECT count(*) FROM {pq([p])} b JOIN ep e USING(eid)').fetchone()[0]>0:continue
            copy(db,dest,f"""SELECT b.*,CASE WHEN e.eid IS NULL THEN 'NAO_ELEGIVEL_V4'
                   WHEN pr.conflict THEN 'VETO_CONFLITO' WHEN pr.m_ref IS NOT NULL THEN 'M_CANDIDATO'
                   WHEN g.gpid IS NOT NULL THEN 'G_CANDIDATO' ELSE 'ABSTENCAO' END status_modelo,
                  CASE WHEN pr.m_ref IS NOT NULL THEN 'M'
                       WHEN g.gpid IS NOT NULL AND {q(uf)}='GO' THEN 'G' ELSE b.classe_base END classe_experimental,
                  CASE WHEN pr.m_ref IS NOT NULL THEN 'R_'||pr.m_ref
                       WHEN g.gpid IS NOT NULL AND {q(uf)}='GO' THEN g.gpid ELSE b.pid_base END pid_experimental,
                  CASE WHEN pr.m_ref IS NOT NULL THEN 'EXPERIMENTAL_SEM_HOMOLOGACAO'
                       WHEN g.gpid IS NOT NULL AND {q(uf)}='GO' THEN 'CLUSTER_PROVISORIO' ELSE 'BASE' END nivel_confianca,
                  CASE WHEN pr.screen_ref IS NOT NULL THEN 'R_'||pr.screen_ref END pid_screen,
                  CASE WHEN pr.prata_ref IS NOT NULL THEN 'R_'||pr.prata_ref END pid_prata,
                  pr.m_score score_m,pr.m_margin margem_m,pr.screen_score score_screen,pr.prata_score score_prata,g.gpid pid_g_diagnostico
              FROM {pq([p])} b LEFT JOIN ep e USING(eid) LEFT JOIN pred pr ON e.eid=pr.eid LEFT JOIN gmap g ON e.eid=g.eid""")
            nb=db.execute(f'SELECT count(*) FROM {pq([p])}').fetchone()[0]
            n,m,k=db.execute(f'SELECT count(*),count(DISTINCT row_id),count(pid_experimental) FROM {pq([dest])}').fetchone()
            need(nb==n==m==k,'final row reconciliation')
            need(db.execute(f"SELECT count(*) FROM {pq([dest])} WHERE classe_base IN ('ORIGINAL','C') AND pid_base<>pid_experimental").fetchone()[0]==0,'reference overwritten')
            checkpoint(mark,fp,[dest]);log('FINAL_DONE',uf,comp,n)
    finally:db.close()
def model_pass(a,uf,basepaths):
    c,u,plans,held,fr,chain,idx,svd,pols,fp=configure_model(a,uf)
    parents=[c.v2,c.v3,c.v4b,c.v4c,c.v4d,c.v4e,c.v4f,c.v4g,c.v4h,c.v4j,c.v4k,c.v4l,c.v4n,c.v4o,c.v4p,c.v4q,c.v4qsp,c.v4r,c.sroot,c.troot,c.uroot]
    with contextlib.ExitStack() as stack:
        for p in dict.fromkeys(parents):u.q.lock(stack,p)
        u.q.lock(stack,c.output,True)
        # The V4S/V4U fast-spill strategy was already tested on bureta.
        # New files only, with 120 GB headroom; no service changes.
        if a.fast_spill:
            import tempfile
            fast=Path(a.fast_spill);fast.mkdir(parents=True,exist_ok=True,mode=0o700)
            need(not fast.is_symlink() and fast.stat().st_uid==os.getuid() and fast.stat().st_mode&0o077==0,'private spill')
            need(fast.stat().st_dev!=a.output.stat().st_dev,'spill same device')
            temp=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='v5a_',dir=fast)))
            old=u.g.orig_connect
            def conn(ctx,spill):
                need(shutil.disk_usage(fast).free>=340*10**9,'fast spill insufficient')
                d=Path(tempfile.mkdtemp(dir=temp));db=old(ctx,d)
                db.execute("SET max_temp_directory_size='220GB'").fetchall();return db
            stack.enter_context(patch.object(u.g,'orig_connect',side_effect=conn))
        iv=prepare_targets(a,c,u,plans,basepaths,fp)
        if iv is None:return dict(eligible=None,scored=0,status='TARGET_PREP_PENDING')
        completed=predictions(c,iv);side={}
        try:
            for sp in iv['samples']:
                if not guard(c):break
                folder=c.p/'blocks'/sp['name']
                if (folder/'prediction.json').exists():continue
                z=sp['scenario'];pl=plans[z]
                if z not in side:side[z]=u.n.sidecars(c,pl) if uf=='GO' else u.f.sidecars(c,pl)
                log('SCORE_START',uf,sp['name'],sp['groups'])
                infer_block(a,c,u,sp,pl,held,side[z],fr,chain,idx,svd,pols)
                completed=predictions(c,iv)
                atomic(a.output/f'{uf}_score_status.json',dict(status='RUNNING',blocks_done=len(completed),
                     blocks_planned=len(iv['samples']),eligible=iv['eligible'],scored=sum(sp0['groups'] for sp0 in iv['samples'] if (c.p/'blocks'/sp0['name']/'prediction.json').exists())))
        except u.t.BudgetStop as err:log('SCORE_BUDGET',uf,str(err))
        completed=predictions(c,iv);scored=sum(x['groups'] for x in iv['samples'] if (c.p/'blocks'/x['name']/'prediction.json').exists())
        db=con(a,c.output/'spill_metrics',a.light_memory)
        try:
            aggregate=[]
            for p in completed:
                rr=rows(db,f"""SELECT count(*) grupos,count(*) FILTER(WHERE with_candidate) com_candidato,
                    count(*) FILTER(WHERE conflict) conflito,count(m_ref) m,count(screen_ref) screen,count(prata_ref) prata FROM {pq([p])}""")[0]
                aggregate.append(dict(uf=uf,bloco=p.parent.name,**rr))
            save_tsv(a.output/f'{uf}_blocos.tsv',aggregate)
            # Partial experimental QC at original row grain, before G.
            if completed:
                save_tsv(a.output/f'{uf}_scores_pcdt.tsv',rows(db,f"""SELECT b.uf,b.competencia,b.pcdt,count(*) registros_elegiveis,
                    count(*) FILTER(WHERE p.eid IS NOT NULL) registros_avaliados,
                    count(*) FILTER(WHERE p.m_ref IS NOT NULL) m,
                    count(*) FILTER(WHERE p.screen_ref IS NOT NULL) screen,
                    count(*) FILTER(WHERE p.prata_ref IS NOT NULL) prata
                    FROM {pq(basepaths)} b JOIN {pq([c.p/'eligible.parquet'])} e USING(eid)
                    LEFT JOIN {pq(completed)} p USING(eid) GROUP BY ALL ORDER BY 1,2,3"""))
        finally:db.close()
        cl=None
        if scored==iv['eligible'] and guard(c):
            if scored:cl=cluster(a,c,u,iv,completed)
            else:
                cl=c.p/'clusters.parquet';db=con(a,c.output/'spill_empty',a.light_memory)
                try:
                    if not cl.exists():copy(db,cl,'SELECT NULL::VARCHAR eid,NULL::VARCHAR gpid WHERE false')
                finally:db.close()
            if cl is not None:finalize(a,c,iv,completed,cl,basepaths)
        v=dict(status='SCORED' if scored==iv['eligible'] else 'PARTIAL',eligible=iv['eligible'],scored=scored,
               blocks_done=len(completed),blocks_planned=len(iv['samples']),clustering_complete=cl is not None,
               policies=POLICIES[uf],precision_on_unlabelled=None,independent_test_required=True,production_assignments=0)
        atomic(a.output/f'{uf}_score_status.json',v);return v
def pack(a):
    import tarfile,io
    dest=a.pack;files=[]
    # No private rows, IDs, model files, paths to original file lists, logs,
    # or source tokens are ever placed in the export.
    for p in sorted(a.output.iterdir()):
        if p.is_file() and p.suffix in ('.json','.tsv') and p.name!='manifest.json' and p.name!='.lock':files.append(p)
    need(bool(files),'no aggregate results')
    tmp=dest.with_suffix('.tmp');limit=9_000_000
    with tarfile.open(tmp,'w:gz') as tf:
        included=[];omitted=[]
        for p in files:
            if p.stat().st_size>limit:
                # For very large TSVs, collapse by uf, PCDT and class,
                # dropping the competence axis rather than arbitrary top-N.
                if p.suffix=='.tsv':
                    groups=defaultdict(lambda:defaultdict(int))
                    with p.open() as f:
                        for x in csv.DictReader(f,delimiter='\t'):
                            k=tuple((z,x[z]) for z in ('uf','pcdt','classe','status','ano') if z in x)
                            for col in ('registros','ausentes','originais','registros_elegiveis','registros_avaliados','m','screen','prata'):
                                if x.get(col,'').isdigit():groups[k][col]+=int(x[col])
                    text=json.dumps([dict(k,**v) for k,v in sorted(groups.items())],ensure_ascii=False).encode()
                    ti=tarfile.TarInfo(p.stem+'_resumo.json');ti.size=len(text);ti.mode=0o600;tf.addfile(ti,io.BytesIO(text))
                omitted.append(p.name);continue
            tf.add(p,arcname=p.name);included.append(p.name)
        data=json.dumps(dict(included=included,summarized_or_omitted=omitted,private_data=False),indent=2).encode()
        ti=tarfile.TarInfo('EXPORT_MANIFEST.json');ti.size=len(data);ti.mode=0o600;tf.addfile(ti,io.BytesIO(data))
    os.replace(tmp,dest);log('PACK',dest)
def selftest():
    import tempfile
    import duckdb
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);p=root/'AM/uf=GO/competencia=202501/amgo2501.parquet';p.parent.mkdir(parents=True)
        db=duckdb.connect()
        db.execute("CREATE TABLE ex(ap_cnspcn VARCHAR,ap_autoriz VARCHAR,ap_cmp VARCHAR,ap_gestao VARCHAR,ap_cidpri VARCHAR,ap_sexo VARCHAR)").fetchall()
        items=[('123456789012345','101','202501','520000','M050','F'),(None,'101','202501','520000','M050','F'),
            ('000000000000000','202','202501','520000','M050','M'),('','202','202501','520000','M050','M'),
            (None,'303','202501','520000','M050','F'),('123456789012346','404','202501','520000','M050','F'),
            ('123456789012347','404','202501','520000','M050','F'),(None,'404','202501','520000','M050','F'),
            ('invalid','505','202501','520000','M050','F'),(None,'505','202501','520000','M050','F')]
        db.executemany('INSERT INTO ex VALUES (?,?,?,?,?,?)',items).fetchall();copy(db,p,'SELECT * FROM ex');db.close()
        a=SimpleNamespace(output=root/'out',code='synthetic',light_memory='1GB',memory='1GB',mapping={'M050':'012_ARU'},mapping_sha='test')
        a.output.mkdir();f=[stat(p)];r=rank_task(a,root,'GO','202501',f)
        need(r['registros']==10 and r['ausente']==6 and r['formato_v2']==3 and r['outros']==1,'missing counts')
        dst=base_task(a,root,'GO','202501',f)
        db=duckdb.connect()
        x=db.execute(f'SELECT source_row,classe_base,pid_base FROM {pq([dst])} ORDER BY source_row').fetchall();db.close()
        need([z[1] for z in x]==['ORIGINAL','C','S','S','U','ORIGINAL','ORIGINAL','U','U','U'],'provenance cases')
        need(x[0][2]==x[1][2] and x[2][2]==x[3][2] and x[6][2]!=x[7][2],'grouping')
        need(base_task(a,root,'GO','202501',f)==dst,'resume')
        log('SELFTEST_OK V5A native ledger, conflicts, missing, row grain and resume')
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output',type=Path,default=ROOT/'pid_v5a_20261226')
    ap.add_argument('--uf',nargs='+',choices=sorted(UFS.values()),default=['GO','SP'])
    ap.add_argument('--start',default='200801');ap.add_argument('--end',default='202612')
    ap.add_argument('--inventory-from',default='202501');ap.add_argument('--workers',type=int,default=4)
    ap.add_argument('--light-memory',default='4GB');ap.add_argument('--memory',default='22GB')
    ap.add_argument('--sql-threads',type=int,default=1);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--min-free-gib',type=float,default=5);ap.add_argument('--max-rss-gib',type=float,default=26)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--budget-min',type=int,default=900)
    ap.add_argument('--go-min',type=int,default=180)
    ap.add_argument('--fast-spill',type=Path);ap.add_argument('--inventory-only',action='store_true')
    ap.add_argument('--base-only',action='store_true');ap.add_argument('--self-test',action='store_true')
    ap.add_argument('--pack',type=Path)
    a=ap.parse_args();os.umask(0o077)
    if a.self_test:
        selftest();return
    need(a.output.resolve()==(ROOT/'pid_v5a_20261226').resolve(),'only new V5A output')
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);need(a.output.stat().st_mode&0o077==0,'private output permissions')
    if a.pack:pack(a);return
    need(1<=a.workers<=4 and a.light_memory in ('2GB','3GB','4GB') and a.memory in ('16GB','18GB','20GB','22GB')
        and a.sql_threads==1 and 1<=a.ml_threads<=10 and 1000<=a.chunk<=10000 and 4<=a.min_free_gib<=16 and 10<=a.budget_min<=1440 and 10<=a.go_min<=1440,'unsafe resources')
    need(a.start=='200801' and a.end>='202608' and a.start<=a.inventory_from<=a.end,'full scope required')
    a.start_time=time.monotonic();lo=a.start;a.start=a.start_time;a.code=sha(__file__);a.mapping=cid_map()
    a.mapping_sha=hashlib.sha256(json.dumps(a.mapping,sort_keys=True).encode()).hexdigest()
    with (a.output/'.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        cfg,root=source();inv=inventory(root,lo,a.end)
        need(inv,'native AM inventory empty')
        fps=dict(code=a.code,source=str(root),selected_ufs=sorted(set(a.uf)),start=lo,end=a.end,inventory_from=a.inventory_from,
                 native_inputs=[dict(uf=u,comp=c,files=f) for (u,c),f in sorted(inv.items())],v2_manifest=sha(V2/'manifest.json'),mapping=a.mapping_sha)
        mark=a.output/'manifest.json'
        if mark.exists():need(read(mark)==fps,'source/config changed; do not mix snapshots')
        else:atomic(mark,fps)
        a.msha=sha(mark)
        def status(s,**kw):atomic(a.output/'status.json',dict(status=s,production_assignments=0,independent_test_required=True,
             test_consumed=False,scope='AM integral experimental, no SABEIS updates',elapsed_minutes=round((time.monotonic()-a.start)/60,2),**kw))
        summaries={};models={}
        try:
            status('INVENTORY');national(a,root,inv)
            if a.inventory_only:status('INVENTORY_ONLY',inventory=read(a.output/'inventory_status.json'));return
            tasks=[]
            for uf in a.uf:
                exp=verify_source(cfg,root,inv,uf) if uf in ('GO','SP') else {}
                for (u,c),fs in inv.items():
                    if u!=uf:continue
                    pp=V2/'private'/f'mes_{uf}_{c}'/'mensal.parquet'
                    if c in exp:
                        need(pp.is_file(),'missing V2 monthly '+str(pp))
                        mm=read(pp.parent/'done.json');need(mm['digest']==read(V2/'manifest.json')['digest'] and mm['files'][pp.name]==pp.stat().st_size,'monthly checkpoint')
                    else:pp=None
                    tasks.append((uf,c,fs,pp))
            tasks.sort(key=lambda x:(-int(x[1]),sum(z[1] for z in x[2])))
            status('BASE_RUNNING',planned_partitions=len(tasks))
            for i,p in enumerate(queue(a,tasks,lambda u,c,fs,pp:base_task(a,root,u,c,fs,pp)),1):
                status('BASE_RUNNING',planned_partitions=len(tasks),done_in_queue=i)
            for uf in a.uf:summaries[uf]=qc(a,uf,inv)
            status('BASE_READY' if all(x['competencias_base']==x['competencias_fonte'] for x in summaries.values()) else 'BASE_PARTIAL',uf=summaries)
            if not a.base_only:
                for uf in a.uf:
                    if uf not in POLICIES or not guard(a):continue
                    if summaries[uf]['competencias_base']!=summaries[uf]['competencias_fonte']:continue
                    ps=sorted((a.output/'private'/'base'/uf).glob('*/rows.parquet'))
                    status('MODEL_RUNNING',uf=summaries,models=models,active_uf=uf)
                    try:models[uf]=model_pass(a,uf,ps)
                    except Exception as err:
                        import traceback
                        log('MODEL_FAILED',uf,type(err).__name__);traceback.print_exc();models[uf]=dict(status='FAILED',error_type=type(err).__name__);continue
                    finally:
                        gc.collect()
                        summaries[uf]=qc(a,uf,inv)
            ok=all(v['competencias_base']==v['competencias_fonte'] and v['competencias_fonte']>0 for v in summaries.values())
            final=ok and all(v['competencias_final']==v['competencias_fonte'] for v in summaries.values())
            state='V5A_COMPLETE_EXPERIMENTAL' if final else 'V5A_BASE_COMPLETE_MODEL_PENDING' if ok else 'V5A_PARTIAL'
            status(state,uf=summaries,models=models,inventory=read(a.output/'inventory_status.json'))
        except BaseException as err:
            status('V5A_FAILED',error_type=type(err).__name__,uf=summaries,models=models);raise
if __name__=='__main__':main()
