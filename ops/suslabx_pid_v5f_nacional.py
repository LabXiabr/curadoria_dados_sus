#!/usr/bin/env python3
"""V5F national administrative audit + observed cluster IQ, never production.
Source machine: bureta. Private reduced profiles only, pipeta via SSH.
No model training or access to TEST. Source and reference never modified.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,csv,fcntl,hashlib,json,math,re,shutil,subprocess,tarfile,time
from collections import defaultdict
from pathlib import Path
import duckdb

ROOT=Path('/dados/abertos/suslabx/state/identity')
A5=ROOT/'pid_v5a_20261226'
E5=Path('/var/tmp/erlen_v5e_bureta_ferre')
UF=dict(zip('RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split(),
            '11 12 13 14 15 16 17 21 22 23 24 25 26 27 28 29 31 32 33 35 41 42 43 50 51 52 53'.split()))
SUBS=('AM','AQ','AR')
REF_PREFIX='sia:ap_cnspcn:raw:v1:'
RAW_PATTERN='[0-9âäÇüé'+chr(127)+'|{}~]{15}'
MAP_SHA='8d4ada44c2522b89a92cdd8eb01de392f285881a6867ebe34e21f3bb7277c57c'
SSH=['ssh','-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=20','-o','ServerAliveCountMax=2']
SCP=['scp','-q','-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=20','-o','ServerAliveCountMax=2']
MONTHS=[f'{y}{m:02d}' for y in range(2008,2027) for m in range(1,13)]
SCOPES=['APAC','PA']
def need(b,m):
    if not b:raise RuntimeError(m)
def log(*x):print(time.strftime('%Y-%m-%d %H:%M:%S'),*x,flush=True)
def q(x):return "'"+str(x).replace("'","''")+"'"
def col(k):return '"'+k.replace('"','""')+'"'
def pq(fs):return 'read_parquet(['+','.join(q(p) for p in fs)+'],hive_partitioning=false,union_by_name=true)'
def h(p):
    a=hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda:f.read(1<<20),b''):a.update(b)
    return a.hexdigest()
def st(p):
    p=Path(p);s=p.stat();return [str(p),s.st_size,s.st_mtime_ns]
def verify(fs):need(all(st(x[0])==x for x in fs),'source changed')
def rd(p):return json.loads(Path(p).read_text())
def atomic(p,x):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700);t=p.with_suffix('.tmp');t.write_text(json.dumps(x,sort_keys=True,indent=2,allow_nan=False)+'\n');os.replace(t,p)
def bind(p,x):
    if p.exists():need(rd(p)==x,'checkpoint manifest mismatch: '+str(p))
    else:atomic(p,x)
def tsv(p,rs,fields=None):
    p=Path(p);t=p.with_suffix('.tmp');fields=fields or (list(rs[0]) if rs else ['status'])
    with t.open('w',newline='') as f:
        w=csv.DictWriter(f,fields,delimiter='\t',extrasaction='ignore');w.writeheader();w.writerows(rs)
    os.replace(t,p)
def query(db,s):
    c=db.execute(s);ks=[z[0] for z in c.description];return [dict(zip(ks,z)) for z in c.fetchall()]
def run(db,s):db.execute(s).fetchall()
def copy(db,p,s):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700);t=p.with_suffix('.tmp.parquet')
    if t.exists():t.unlink()
    run(db,f'COPY ({s}) TO {q(t)} (FORMAT PARQUET, COMPRESSION ZSTD)');os.replace(t,p)
def private(p):
    p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(p.is_dir() and not p.is_symlink() and p.stat().st_uid==os.getuid() and not p.stat().st_mode&0o077,'private directory: '+str(p));return p
def status(a,s,**kv):
    a.progress.update(kv);atomic(a.output/'status.json',dict(status=s,mode=a.mode,elapsed_minutes=round((time.monotonic()-a.start)/60,2),production_assignments=0,
        independent_test_required=True,test_consumed=False,run_id=getattr(a,"run_id",None),**a.progress))
class Stop(Exception):pass
def guard(a):
    if time.monotonic()-a.start>=a.budget_min*60:raise Stop('budget')
    if a.mode=='self-test':return
    av=int(next(z.split()[1] for z in Path('/proc/meminfo').read_text().splitlines() if z.startswith('MemAvailable:')))/1048576
    rss=int(next(z.split()[1] for z in Path('/proc/self/status').read_text().splitlines() if z.startswith('VmRSS:')))/1048576
    if av<5 or rss>a.max_rss_gib:raise Stop('memory headroom')
    if shutil.disk_usage(a.output).free<120*10**9:raise Stop('NVMe headroom')
    for p in Path('/sys/class/hwmon').glob('hwmon*'):
        try:
            n=(p/'name').read_text().strip()
            for t in p.glob('temp*_input'):
                l=t.with_name(t.name.replace('_input','_label'))
                if l.exists() and l.read_text().strip() not in ('Tctl','Composite'):continue
                v=int(t.read_text())
                if n=='k10temp' and v>=(82000 if a.mode=='iq' else 87000):raise Stop('CPU temperature')
                if n=='nvme' and v>=73000:raise Stop('NVMe temperature')
        except OSError:pass
def con(a):
    db=duckdb.connect();p=private(a.output/'spill')
    for s in (f'SET threads={a.threads}',f'SET memory_limit={q(a.memory)}',f'SET temp_directory={q(p)}',"SET max_temp_directory_size='90GB'","SET preserve_insertion_order=false"):run(db,s)
    return db
def mi(c):return int(c[:4])*12+int(c[4:])-1
def absent(x):return f"({x} IS NULL OR {x}='' OR regexp_full_match({x},'0+'))"
def valid(x):return f"coalesce(regexp_full_match({x},{q(RAW_PATTERN)}) AND length(replace({x},left({x},1),''))>0 AND left({x},2)<>'99',false)"
def pcode(x):return f"CASE WHEN regexp_full_match({x},'[0-9]{{1,10}}') THEN left(lpad({x},10,'0'),4) ELSE 'INVALIDO' END"
def auth_ok():return "coalesce(regexp_full_match(auth,'[0-9]{1,15}') AND regexp_matches(auth,'[1-9]'),false)"
def sx(x):return f"CASE upper({x}) WHEN 'M' THEN 1 WHEN '1' THEN 1 WHEN 'F' THEN 2 WHEN '2' THEN 2 ELSE 0 END"
def age(x):return f"CASE WHEN regexp_full_match({x},'[0-9]{{1,3}}') AND try_cast({x} AS INTEGER) BETWEEN 0 AND 120 THEN try_cast({x} AS INTEGER) END"
def cid(x):return f"upper(replace(trim({x}),'.',''))"
def table(db,name,sql):run(db,'CREATE OR REPLACE TEMP TABLE '+name+' AS '+sql)
def inventory(root):
    inv=defaultdict(list);seen=set()
    for f in sorted(root.rglob('*.parquet')):
        rel=f.relative_to(root);s=rel.parts[0].upper()
        if s not in SUBS+('PA',):continue
        z=dict(x.split('=',1) for x in rel.parts[:-1] if '=' in x);u=z.get('uf','').upper();c=z.get('competencia','')
        if u not in UF or c not in MONTHS:continue
        if s=='PA' and c<'202501':continue
        k=(s,u,c,f.name.lower());need(k not in seen,'duplicate physical source '+str(k));seen.add(k)
        need(f.resolve().is_relative_to(root),'source outside snapshot');inv[s,u,c].append(st(f.resolve()))
    return inv
AP_FIELDS=('ap_cnspcn','ap_autoriz','ap_cmp','ap_gestao','ap_cidpri','ap_pripal','ap_sexo','ap_idade')
PA_FIELDS=('pa_autoriz','pa_cmp','pa_gestao','pa_cidpri','pa_proc_id','pa_sexo','pa_idade','pa_docorig')
def projection(db,fs,fields,required):
    out=[]
    for f,_,_ in fs:
        src=pq([f]);cs={r[0].lower() for r in db.execute('DESCRIBE SELECT * FROM '+src).fetchall()}
        if not set(required)<=cs:return None
        out.append('SELECT '+','.join(('trim(cast('+col(k)+' AS VARCHAR))' if k in cs else 'NULL::VARCHAR')+' AS '+col(k) for k in fields)+' FROM '+src)
    return ' UNION ALL '.join(out)
def profile_sql(src,c):
    return f"""SELECT ref,sub,comp,pcdt,cid3,procgrp,count(*)::BIGINT n,
       count(*) FILTER(WHERE classe='ORIGINAL')::BIGINT n_original,
       count(*) FILTER(WHERE classe='C')::BIGINT n_c,
       count(*) FILTER(WHERE key_eval)::BIGINT n_key,
       count(*) FILTER(WHERE key_eval AND conflict)::BIGINT n_conflict,
       count(*) FILTER(WHERE sx>0)::BIGINT n_sex,bit_or(sx)::INTEGER sex_mask,
       count(*) FILTER(WHERE age IS NOT NULL AND cmp=comp)::BIGINT n_age,
       max({mi(c)}-12*age-12) FILTER(WHERE age IS NOT NULL AND cmp=comp)::INTEGER b_lo,
       min({mi(c)}-12*age) FILTER(WHERE age IS NOT NULL AND cmp=comp)::INTEGER b_hi,
       count(*) FILTER(WHERE key_eval AND sx>0 AND age IS NOT NULL AND cmp=comp)::BIGINT n_doc
       FROM {src} WHERE ref IS NOT NULL GROUP BY ALL"""
def count_sql(src):
    return f"""SELECT sub,comp,pcdt,cid3,procgrp,count(*)::BIGINT registros,
       count(*) FILTER(WHERE classe='ORIGINAL')::BIGINT originais,
       count(*) FILTER(WHERE classe='C')::BIGINT recuperaveis_c,
       count(*) FILTER(WHERE classe='U')::BIGINT nao_resolvidos,
       count(*) FILTER(WHERE missing_raw)::BIGINT cnspcn_ausentes,
       count(*) FILTER(WHERE invalid_raw)::BIGINT outros_formatos,
       count(*) FILTER(WHERE key_eval)::BIGINT chaves_avaliadas,
       count(*) FILTER(WHERE key_eval AND conflict)::BIGINT conflitos,
       count(*) FILTER(WHERE sx>0)::BIGINT sexo_informado,
       count(*) FILTER(WHERE age IS NOT NULL AND cmp=comp)::BIGINT idade_informada
       FROM {src} GROUP BY ALL"""
def make_map(db,mp):
    run(db,'CREATE TEMP TABLE pcdts(cid VARCHAR,pcdt VARCHAR)')
    db.executemany('INSERT INTO pcdts VALUES (?,?)',list(mp.items())).fetchall()
def classify_month(a,db,inv,uf,c,skip_pa=False,compare=True):
    folder=private(a.output/'private'/'month'/uf/c);marker=folder/'done.json';out=folder/'perfil.parquet'
    fs={s:sorted(inv.get((s,uf,c),[])) for s in SUBS+('PA',)}
    fp=dict(code=h(__file__),mapping=MAP_SHA,uf=uf,comp=c,sources=fs,pa=(c>='202501' and not skip_pa))
    if marker.exists():
        x=rd(marker);need(x['fp']==fp,'monthly checkpoint changed');need(st(out)==x['profile'],'profile changed');verify([t for z in fs.values() for t in z]);return x
    verify([t for z in fs.values() for t in z])
    parsed={};met=[]
    for s in SUBS:
        p=projection(db,fs[s],AP_FIELDS,('ap_cnspcn',)) if fs[s] else None
        met.append(dict(uf=uf,comp=c,sub=s,status='READY' if p else 'SCHEMA_PENDING' if fs[s] else 'NO_SOURCE',arquivos=len(fs[s]),bytes=sum(x[1] for x in fs[s])))
        if p:parsed[s]=p
    complete=len(parsed)==3
    ap=[]
    for s,p in parsed.items():
        ap.append(f"""SELECT {q(s)} sub,{q(c)} comp,ap_cmp cmp,ap_autoriz auth,
           CASE WHEN regexp_full_match(ap_gestao,'[0-9]{{6,7}}') THEN left(ap_gestao,2) END gestor,
           ap_cnspcn raw,{cid('ap_cidpri')} cid,{pcode('ap_pripal')} procgrp,{sx('ap_sexo')} sx,{age('ap_idade')} age FROM ({p})""")
    if ap:table(db,'ap0',' UNION ALL '.join(ap))
    else:run(db,"CREATE OR REPLACE TEMP TABLE ap0(sub VARCHAR,comp VARCHAR,cmp VARCHAR,auth VARCHAR,gestor VARCHAR,raw VARCHAR,cid VARCHAR,procgrp VARCHAR,sx INTEGER,age INTEGER)")
    table(db,'ap1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
       {absent('raw')} missing_raw,{valid('raw')} valid_raw,
       CASE WHEN {valid('raw')} THEN 'R_'||sha256({q(REF_PREFIX)}||raw) END own_ref,
       coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp,false) key_ok
       FROM ap0 a LEFT JOIN pcdts m USING(cid)""")
    # One key within the source UF; cross-UF transfer and incomplete subtypes are not inferred.
    table(db,'keys',"""SELECT gestor,auth,cmp,count(DISTINCT raw) FILTER(WHERE NOT missing_raw) nraw,
       min(own_ref) own_ref,bit_or(sx) sm,count(*) FILTER(WHERE sub='AM' AND procgrp='0604') a0604,
       count(*) FILTER(WHERE sub IN ('AQ','AR') AND procgrp='0304') a0304 FROM ap1 WHERE key_ok GROUP BY ALL""")
    table(db,'assigned',f"""SELECT a.sub,a.comp,a.cmp,a.pcdt,a.cid3,a.procgrp,a.sx,a.age,a.missing_raw,
       (NOT a.missing_raw AND NOT a.valid_raw) invalid_raw,coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
       coalesce(k.nraw>1 OR k.sm=3,false) conflict,
       CASE WHEN a.valid_raw THEN 'ORIGINAL'
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN 'C' ELSE 'U' END classe,
       CASE WHEN a.valid_raw THEN a.own_ref
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN k.own_ref END ref
       FROM ap1 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp""")
    apcounts=query(db,count_sql('assigned'))
    expected=db.execute('SELECT count(*) FROM ap0').fetchone()[0]
    need(expected==sum(x['registros'] for x in apcounts),'APAC conservation')
    # Reuse prior V5A native counts if the physical snapshot is identical.
    rc='NAO_EXISTE'
    old=A5/'inventory'/uf/c/'counts.json'
    if compare and old.exists() and 'AM' in parsed:
        o=rd(old)
        if sorted(o['fingerprint']['files'])==fs['AM']:
            a0=[x for x in apcounts if x['sub']=='AM'];sums=lambda k:sum(x[k] for x in a0)
            need(sums('registros')==o['counts']['registros'] and sums('cnspcn_ausentes')==o['counts']['ausente'] and sums('originais')==o['counts']['formato_v2'] and sums('outros_formatos')==o['counts']['outros'],'V5A count mismatch')
            rc='V5A_RECONCILIADO'
        else:rc='SNAPSHOT_DIFERENTE'
    pacounts=[]
    if c>='202501' and not skip_pa:
        p=projection(db,fs['PA'],PA_FIELDS,('pa_proc_id','pa_autoriz','pa_cmp','pa_gestao','pa_docorig')) if fs['PA'] else None
        met.append(dict(uf=uf,comp=c,sub='PA',status=('READY' if complete else 'APAC_INCOMPLETE') if p else 'SCHEMA_PENDING' if fs['PA'] else 'NO_SOURCE',arquivos=len(fs['PA']),bytes=sum(x[1] for x in fs['PA'])))
        if p:
            table(db,'pa0',f"""SELECT 'PA' sub,{q(c)} comp,pa_cmp cmp,pa_autoriz auth,
              CASE WHEN regexp_full_match(pa_gestao,'[0-9]{{6,7}}') THEN left(pa_gestao,2) END gestor,
              pa_docorig doc,{cid('pa_cidpri')} cid,{pcode('pa_proc_id')} procgrp,{sx('pa_sexo')} sx,{age('pa_idade')} age
              FROM ({p}) WHERE {pcode('pa_proc_id')} IN ('0604','0304')""")
            table(db,'pa1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
              coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp AND doc IN ('P','S'),false) key_ok
              FROM pa0 a LEFT JOIN pcdts m USING(cid)""")
            # Sex contradiction veto, and APAC subtype required. PA counts are physical rows, not people.
            table(db,'pa_assign',f"""SELECT a.sub,a.comp,a.cmp,a.pcdt,a.cid3,a.procgrp,a.sx,a.age,
                false missing_raw,false invalid_raw,coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
                coalesce(k.nraw>1 OR k.sm=3 OR (a.sx>0 AND k.sm>0 AND a.sx<>k.sm),false) conflict,
                CASE WHEN {str(complete).lower()} AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3
                  AND (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND ((a.procgrp='0604' AND k.a0604>0) OR (a.procgrp='0304' AND k.a0304>0)) THEN 'C' ELSE 'U' END classe,
                CASE WHEN {str(complete).lower()} AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3
                  AND (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND ((a.procgrp='0604' AND k.a0604>0) OR (a.procgrp='0304' AND k.a0304>0)) THEN k.own_ref END ref
                FROM pa1 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp""")
            pacounts=query(db,count_sql('pa_assign'))
            need(db.execute('SELECT count(*) FROM pa0').fetchone()[0]==sum(x['registros'] for x in pacounts),'PA conservation')
    # APAC evidence only for IQ; PA-linked counts are available for reporting but do not strengthen that evidence.
    profile=profile_sql('assigned',c) + (' UNION ALL '+profile_sql('pa_assign',c) if pacounts else '')
    copy(db,out,profile)
    counts=apcounts+pacounts
    for z in counts:
        z['uf']=uf;z['apac_completo']=complete;z['v5a']=rc if z['sub']=='AM' else 'NA'
        need(z['originais']+z['recuperaveis_c']+z['nao_resolvidos']==z['registros'],'cohort conservation')
    n=db.execute(f'SELECT coalesce(sum(n),0) FROM {pq([out])}').fetchone()[0]
    need(n==sum(z['originais']+z['recuperaveis_c'] for z in counts),'profile counts')
    verify([t for z in fs.values() for t in z])
    x=dict(fp=fp,profile=st(out),counts=counts,availability=met,apac_completo=complete)
    atomic(marker,x);log('MONTH_DONE',uf,c,expected,sum(z['registros'] for z in pacounts),rc);return x

def rollup(rs,keys,values):
    out={}
    for r in rs:
        k=tuple(r.get(x) for x in keys);z=out.setdefault(k,{x:r.get(x) for x in keys}|{x:0 for x in values})
        for x in values:z[x]+=int(r.get(x) or 0)
    return [out[k] for k in sorted(out,key=lambda k:tuple(str(x) for x in k))]
CV=('registros','originais','recuperaveis_c','nao_resolvidos','cnspcn_ausentes','outros_formatos','chaves_avaliadas','conflitos','sexo_informado','idade_informada')
def coverage(r):
    n=r['registros'];r['pct_admin_potencial']=100*(r['originais']+r['recuperaveis_c'])/n if n else None
    r['pct_original']=100*r['originais']/n if n else None
    r['homologados_p95']=0;r['p95_avaliado']=0
    r['classe_preliminar']='ADMIN_CQ_PENDENTE' if n and r['pct_admin_potencial']>=80 else 'BAIXA_COBERTURA_ADMIN' if n else 'SEM_REGISTROS'
    return r
def month_markers(a):
    return [rd(p) for p in sorted((a.output/'private'/'month').glob('*/*/done.json'))]
def report_source(a,inv):
    xs=month_markers(a);rs=[];met=[]
    for x in xs:
        rs+=x['counts'];met+=x['availability']
    scan={(z['uf'],z['comp'],z['sub']) for z in met}
    for u in sorted(UF):
        for c in MONTHS:
            for s in SUBS+(('PA',) if c>='202501' else ()):
                if (u,c,s) not in scan:
                    fs=inv.get((s,u,c),[]);met.append(dict(uf=u,comp=c,sub=s,status='PENDING' if fs else 'NO_SOURCE',arquivos=len(fs),bytes=sum(x[1] for x in fs)))
    tsv(a.output/'competencias.tsv',met)
    for z in rs:z['ano']=z['comp'][:4]
    groups=[coverage(z) for z in rollup(rs,['uf','ano','sub','pcdt','procgrp'],CV)]
    tsv(a.output/'pcdt_ano.tsv',groups)
    tsv(a.output/'uf_ano.tsv',[coverage(z) for z in rollup(rs,['uf','ano','sub','procgrp'],CV)])
    tsv(a.output/'uf_comp.tsv',[coverage(z) for z in rollup(rs,['uf','comp','sub','procgrp'],CV)])
    tsv(a.output/'onco_cid3_ano.tsv',[coverage(z) for z in rollup([r for r in rs if r['sub'] in ('AQ','AR') or r['procgrp']=='0304'],['uf','ano','sub','cid3','procgrp'],CV)])
    # Retain exact monthly PCDT summaries locally; modest archive contains annual and monthly UF totals.
    tsv(a.output/'pcdt_mensal.tsv',[coverage(z) for z in rollup(rs,['uf','comp','sub','pcdt','procgrp'],CV)])
    tsv(a.output/'disponibilidade_ano.tsv',rollup([dict(uf=z['uf'],ano=z['comp'][:4],sub=z['sub'],status=z['status'],meses=1) for z in met],['uf','ano','sub','status'],['meses']))
    # Existing V5E is an independent experimental layer: reuse summaries, no implicit promotion.
    if (E5/'status.json').exists():
        e=rd(E5/'status.json');atomic(a.output/'v5e_status.json',e)
        if (E5/'pcdt.tsv').is_file():
            src=E5/'pcdt.tsv';dest=a.output/'v5e_pcdt.tsv';t=dest.with_suffix('.tmp');shutil.copyfile(src,t);os.replace(t,dest)
    return len(xs)
def make_bundle(a,db,uf,year):
    key=f'{uf}_{year}';folder=private(a.output/'bundles'/key);ready=a.output/'ready'/f'{key}.json'
    xs=[rd(a.output/'private'/'month'/uf/c/'done.json') for c in MONTHS if c[:4]==year
        and (a.output/'private'/'month'/uf/c/'done.json').exists()]
    # Called after all available source months for this UF-year are examined.
    marks=[x['profile'] for x in xs];mp=[z['counts'] for z in xs];rs=[r for vals in mp for r in vals]
    fingerprint=hashlib.sha256(json.dumps([x['fp'] for x in xs],sort_keys=True).encode()).hexdigest()
    if ready.exists():
        x=rd(ready);need(x['fingerprint']==fingerprint,'bundle changed');return
    if not xs:return
    p=folder/'perfil.parquet';t=folder/'counts.json'
    copy(db,p,'SELECT * FROM '+pq([z[0] for z in marks]))
    # Files on authorized local SSH only; no raw CNS, auth, row_id or dates of birth.
    atomic(t,dict(counts=rs,availability=[z for x in xs for z in x['availability']]))
    x=dict(key=key,uf=uf,ano=year,fingerprint=fingerprint,code=h(__file__),mapping=MAP_SHA,
      files={f.name:dict(size=f.stat().st_size,sha256=h(f)) for f in (p,t)})
    atomic(ready,x);log('BUNDLE_READY',key,p.stat().st_size)
def source(a):
    cfg=rd(ROOT/'med_traj_v2_go_sp_20261213/manifest.json')['config'];root=Path(cfg['root']).resolve()
    need(root.is_dir(),'source root');inv=inventory(root);need(any(k[0]=='AM' for k in inv),'empty inventory')
    mp=rd(a.mapping);bind(a.output/'manifest.json',dict(version='V5F',mode='source',code=h(__file__),map=MAP_SHA,
         source=str(root),inventory_sha=hashlib.sha256(json.dumps(sorted((list(k),v) for k,v in inv.items()),sort_keys=True).encode()).hexdigest()))
    private(a.output/'ready');private(a.output/'bundles')
    db=con(a);make_map(db,mp)
    # Nationwide recent cut first, then history 2015+, then 2008-14.
    years=['2026','2025']+[str(y) for y in range(2024,2014,-1)]+[str(y) for y in range(2014,2007,-1)]
    units=[]
    for y in years:
        for u in sorted(UF,key=lambda u:(u in ('SP','GO'),sum(sum(f[1] for f in inv.get((s,u,c),[])) for c in MONTHS if c.startswith(y) for s in SUBS))):
            cs=[c for c in MONTHS if c.startswith(y) and any(inv.get((s,u,c)) for s in SUBS+(('PA',) if c>='202501' else ()))]
            if cs:units.append((u,y,cs))
    planned=sum(len(t[2]) for t in units);done=report_source(a,inv)
    try:
        for u,y,cs in units:
            guard(a);status(a,'V5F_RUNNING',stage='SOURCE',uf=u,ano=y,months_done=done,months_planned=planned)
            for c in cs:
                guard(a);p=a.output/'private'/'month'/u/c/'done.json';was=p.exists()
                classify_month(a,db,inv,u,c)
                if not was:done+=1
                status(a,'V5F_RUNNING',stage='SOURCE',uf=u,ano=y,active=c,months_done=done,months_planned=planned)
            make_bundle(a,db,u,y)
            if len(list((a.output/'ready').glob('*.json')))%20==0:report_source(a,inv)
        report_source(a,inv)
        status(a,'V5F_COMPLETE',stage='SOURCE_COMPLETE',months_done=done,months_planned=planned,production_ready=False)
    finally:
        report_source(a,inv);db.close()

# ---------- Pipeta: observed IQ and historical membership, grouped by CNS proxy ----------
IQ_AXES=('q_autorizacao_obs','q_sexo_obs','q_temporal_obs','q_documentacao_obs')
FULL_AXES=('p_vinculo','p_pureza_cluster','(1-p_fragmentacao)','q_temporal_obs','q_clinica_obs','q_discriminacao_obs')
def iq_expr(axes,suffix):
    n=len(axes);ok=' AND '.join(f'({x}) BETWEEN 0 AND 1' for x in axes)
    radar='('+'+'.join(f'({x})*({y})' for x,y in zip(axes,axes[1:]+axes[:1]))+f')/{n}.0'
    geom='pow('+'*'.join(f'({x})' for x in axes)+f',1.0/{n})'
    mini='least('+','.join(axes)+')'
    return ','.join(f'CASE WHEN {ok} THEN {e} END iq_pid_{name}{suffix}' for e,name in ((radar,'radar'),(geom,'geom'),(mini,'min')))
def iq_sql(profiles):
    return f"""WITH g AS (
       SELECT ref,sum(n)::BIGINT n,sum(n_original)::BIGINT n_original,sum(n_c)::BIGINT n_c,
          sum(n_key)::BIGINT n_key,sum(n_conflict)::BIGINT n_conflict,sum(n_sex)::BIGINT n_sex,bit_or(sex_mask)::INTEGER sex_mask,
          sum(n_age)::BIGINT n_age,max(b_lo) b_lo,min(b_hi) b_hi,sum(n_doc)::BIGINT n_doc,
          count(DISTINCT comp)::INTEGER meses,count(DISTINCT comp) FILTER(WHERE n_age>0)::INTEGER meses_idade
       FROM {profiles} WHERE sub IN ('AM','AQ','AR') GROUP BY ref
    ), z AS (
       SELECT *,CASE WHEN n_key>0 THEN 1-n_conflict::DOUBLE/n_key END q_autorizacao_obs,
          CASE WHEN n_sex>0 THEN CASE WHEN sex_mask=3 THEN 0.0 ELSE n_sex::DOUBLE/n END END q_sexo_obs,
          CASE WHEN meses_idade>=2 THEN CASE WHEN b_lo<=b_hi THEN 1.0 ELSE 0.0 END END q_temporal_obs,
          CASE WHEN n>0 THEN n_doc::DOUBLE/n END q_documentacao_obs,
          NULL::DOUBLE p_vinculo,NULL::DOUBLE p_pureza_cluster,NULL::DOUBLE p_fragmentacao,
          NULL::DOUBLE q_clinica_obs,NULL::DOUBLE q_discriminacao_obs
       FROM g
    )
    SELECT *, (q_autorizacao_obs IS NOT NULL)::INTEGER+(q_sexo_obs IS NOT NULL)::INTEGER+
        (q_temporal_obs IS NOT NULL)::INTEGER+(q_documentacao_obs IS NOT NULL)::INTEGER iq_n_dim_obs,
       {iq_expr(IQ_AXES,'_obs')},{iq_expr(FULL_AXES,'')}
       FROM z"""
def iq_roll(db,profile,iq,rs,uf,scope,ano):
    # IQ is cohort coverage conditional on observed valid CNS format + structural QC, NOT calibrated probability.
    table(db,'qf',f"""SELECT p.sub,p.pcdt,p.cid3,p.procgrp,
       sum(p.n)::BIGINT admin_perfil,
       sum(p.n) FILTER(WHERE i.iq_n_dim_obs=4)::BIGINT iq_avaliados,
       sum(p.n) FILTER(WHERE i.iq_pid_radar_obs>.95 AND i.iq_pid_min_obs>=.95)::BIGINT iq_obs95,
       sum(p.n) FILTER(WHERE i.sex_mask=3 OR (i.meses_idade>=2 AND i.b_lo>i.b_hi) OR i.n_conflict>0)::BIGINT iq_conflitos,
       count(DISTINCT p.ref)::BIGINT clusters_admin,
       count(DISTINCT p.ref) FILTER(WHERE i.iq_pid_radar_obs>.95 AND i.iq_pid_min_obs>=.95)::BIGINT clusters_obs95
       FROM {profile} p LEFT JOIN {iq} i USING(ref) GROUP BY ALL""")
    by={(x['sub'],x['pcdt'],x['cid3'],x['procgrp']):x for x in query(db,'SELECT * FROM qf')}
    result=[]
    for r in rollup(rs,['sub','pcdt','cid3','procgrp'],CV):
        k=tuple(r[s] for s in ('sub','pcdt','cid3','procgrp'));v=by.get(k,{})
        n=r['registros'];nref=r['originais']+r['recuperaveis_c']
        need(nref==int(v.get('admin_perfil') or 0),'IQ denominator mismatch '+str(k))
        z=dict(uf=uf,ano=ano,escopo=scope,**r)
        for t in ('iq_avaliados','iq_obs95','iq_conflitos','clusters_admin','clusters_obs95'):z[t]=int(v.get(t) or 0)
        z['pct_iq_obs95']=100*z['iq_obs95']/n if n else None;z['pct_admin_potencial']=100*nref/n if n else None
        z['p95_avaliado']=0;z['homologados_p95']=0
        z['classe_preliminar']='CANDIDATA_IQ_OBS' if n and z['pct_iq_obs95']>=80 else 'CQ_INSUFICIENTE'
        result.append(z)
    return result
def source_remote(a):
    o=a.remote
    # Fixed authorized path, not arbitrary shell operands.
    need(re.fullmatch(r'/var/tmp/erlen_v5f_bureta_[a-zA-Z0-9_-]+',o) is not None,'remote path')
    need(re.fullmatch(r'[0-9]{8}_[0-9]{6}',a.run_id) is not None,'run id')
    r=subprocess.run(SSH+['bureta',f"find {o}/ready -maxdepth 1 -type f -name '*.json' -printf '%f\\n' 2>/dev/null; echo __STATUS__; cat {o}/status.json 2>/dev/null || true; echo __FIM__; test ! -s \"$HOME/pid_v5f_bureta_{a.run_id}_FIM.txt\" || echo FINISHED"],
                     capture_output=True,text=True,timeout=60)
    if r.returncode:raise OSError('SSH source unavailable')
    f,s=r.stdout.split('__STATUS__',1);s,fin=s.split('__FIM__',1);keys=sorted({x[:-5] for x in f.splitlines() if re.fullmatch(r'[A-Z]{2}_20\d{2}\.json',x)},key=lambda k:(-int(k[3:]),k[:2]))
    try:st0=json.loads(s.strip())
    except json.JSONDecodeError:st0={}
    if st0.get('run_id')!=a.run_id:
        return [],dict(run_id=a.run_id,status='V5F_FAILED',reason='source launcher ended before processing') if 'FINISHED' in fin else st0
    if 'FINISHED' in fin and st0.get('status')=='V5F_RUNNING':st0['status']='V5F_FAILED'
    return keys,st0
def pull(a,key):
    folder=private(a.output/'private'/'input'/key);done=folder/'ready.json';remote=a.remote
    if done.exists():
        x=rd(done);need(x['code']==h(__file__) and x['mapping']==MAP_SHA,'stale input')
        need(all((folder/name).is_file() and (folder/name).stat().st_size==z['size'] for name,z in x['files'].items()),'local bundle incomplete');return x,folder
    tmp=folder/'ready.incoming';subprocess.run(SCP+[f'bureta:{remote}/ready/{key}.json',str(tmp)],check=True,timeout=90)
    x=rd(tmp);need(x['key']==key and x['code']==h(__file__) and x['mapping']==MAP_SHA and set(x['files'])=={'perfil.parquet','counts.json'},'unexpected bundle')
    for name,z in x['files'].items():
        guard(a);need(shutil.disk_usage(folder).free-z['size']>=120*10**9,'input disk headroom')
        p=folder/name
        if not(p.exists() and p.stat().st_size==z['size'] and h(p)==z['sha256']):
            t=p.with_suffix('.incoming');subprocess.run(SCP+[f'bureta:{remote}/bundles/{key}/{name}',str(t)],check=True,timeout=1800)
            need(t.stat().st_size==z['size'] and h(t)==z['sha256'],'bundle checksum');os.replace(t,p)
    os.replace(tmp,done);return x,folder
def run_iq_year(a,db,key,x,folder):
    dest=private(a.output/'private'/'iq'/key);mark=dest/'done.json';p=dest/'clusters.parquet'
    fp=dict(source=x,code=h(__file__))
    if mark.exists():
        z=rd(mark);need(z['fp']==fp and z['artifact']==st(p),'IQ checkpoint mismatch');return z
    profile=pq([folder/'perfil.parquet']);copy(db,p,iq_sql(profile));rs=rd(folder/'counts.json')['counts']
    result=iq_roll(db,profile,pq([p]),rs,x['uf'],'UF_ANO_APAC_OBSERVADO',x['ano'])
    z=dict(fp=fp,artifact=st(p),rows=result)
    atomic(mark,z);log('IQ_YEAR_DONE',key,len(result));return z
def history_uf(a,db,uf,keys):
    # Only once full 2015-2026 metadata has arrived (missing months remain reported).
    relevant=sorted(k for k in keys if k.startswith(uf+'_') and int(k[3:])>=2015)
    if not relevant:return
    folders=[a.output/'private'/'input'/k for k in relevant]
    years={int(k[3:]) for k in relevant}
    if not set(range(2015,2027))<=years:return
    dest=private(a.output/'private'/'longitudinal'/uf);mark=dest/'done.json';p=dest/'clusters.parquet';fingerprint=[h(f/'ready.json') for f in folders]
    if mark.exists():need(rd(mark)['fingerprint']==fingerprint and rd(mark)['artifact']==st(p),'history changed');return
    guard(a);status(a,'V5F_RUNNING',stage='IQ_HIST_2015_2026',uf=uf)
    profiles=pq([f/'perfil.parquet' for f in folders]);copy(db,p,iq_sql(profiles))
    # Membership uses only originals, prior window before 2025 and same UF.
    # Positive evidence of history is not an estimate for absent CNS in GO/SP.
    table(db,'prior',f"SELECT DISTINCT ref FROM {profiles} WHERE sub IN ('AM','AQ','AR') AND comp<'202501' AND n_original>0")
    prevalence=query(db,f"""WITH r AS (SELECT sub,substr(comp,1,4) ano,pcdt,procgrp,ref,sum(n_original) n
       FROM {profiles} WHERE comp>='202501' AND sub IN ('AM','AQ','AR') AND n_original>0 GROUP BY ALL)
       SELECT sub,ano,pcdt,procgrp,count(*) pessoas_formato_esperado,count(*) FILTER(WHERE p.ref IS NOT NULL) com_historico_mesma_uf,
       sum(n)::BIGINT registros_formato_esperado,sum(n) FILTER(WHERE p.ref IS NOT NULL)::BIGINT registros_com_historico
       FROM r LEFT JOIN prior p USING(ref) GROUP BY ALL""")
    for z in prevalence:z['uf']=uf;z['escopo']='REFERENCIA_ORIGINAL_2015_2024_MESMA_UF';z['pct_pessoas_com_historico']=100*z['com_historico_mesma_uf']/z['pessoas_formato_esperado']
    # Report same historical cluster IQ on only 2025-26 rows, without leaking into model training.
    rs=[r for f in folders if int(f.name[3:])>=2025 for r in rd(f/'counts.json')['counts']]
    result=[]
    for yr in ('2025','2026'):
        recent=pq([a.output/'private'/'input'/f'{uf}_{yr}'/'perfil.parquet'])
        result+=iq_roll(db,recent,pq([p]),[r for r in rs if r['comp'][:4]==yr],uf,'UF_2015_2026_RETROSPECTIVO',yr)
    atomic(mark,dict(fingerprint=fingerprint,artifact=st(p),rows=result,prevalencia=prevalence));log('IQ_HISTORY_DONE',uf)
def iq_report(a):
    rs=[];prev=[]
    for p in sorted((a.output/'private'/'iq').glob('*/done.json')):rs+=rd(p)['rows']
    for p in sorted((a.output/'private'/'longitudinal').glob('*/done.json')):
        z=rd(p);rs+=z['rows'];prev+=z['prevalencia']
    # Cluster counts cannot be summed across CID3: report per CID3 and PCDT distinct not available.
    # PCDT record metrics are additive; do not sum person counts across CID3.
    v=CV+('iq_avaliados','iq_obs95','iq_conflitos','p95_avaliado','homologados_p95')
    rr=rollup(rs,['uf','ano','escopo','sub','pcdt','procgrp'],v)
    for z in rr:
        n=z['registros'];z['pct_iq_obs95']=100*z['iq_obs95']/n if n else None
        z['pct_admin_potencial']=100*(z['originais']+z['recuperaveis_c'])/n if n else None
        z['classe_preliminar']='CANDIDATA_IQ_OBS' if n and z['pct_iq_obs95']>=80 else 'CQ_INSUFICIENTE'
    tsv(a.output/'iq_pcdt_ano.tsv',rr)
    uf0=rollup(rs,['uf','ano','escopo','sub','procgrp'],v)
    for z in uf0:
        n=z['registros'];z['pct_iq_obs95']=100*z['iq_obs95']/n if n else None;z['pct_admin_potencial']=100*(z['originais']+z['recuperaveis_c'])/n if n else None
    tsv(a.output/'iq_uf_ano.tsv',uf0)
    tsv(a.output/'iq_onco_cid3.tsv',[r for r in rs if r['procgrp']=='0304' or r['sub'] in ('AQ','AR')])
    tsv(a.output/'prevalencia_historica.tsv',prev)
def iq(a):
    bind(a.output/'manifest.json',dict(version='V5F',mode='iq',code=h(__file__),map=MAP_SHA,remote=a.remote))
    db=con(a);done=set();last_source={};err=0;last_report=-1
    try:
        while True:
            guard(a)
            try:keys,last_source=source_remote(a);err=0
            except (OSError,subprocess.TimeoutExpired):
                err+=1;status(a,'V5F_RUNNING',stage='WAIT_SOURCE_SSH',ssh_failures=err,bundles_done=len(done));time.sleep(60);continue
            for key in keys:
                guard(a)
                if key in done:continue
                status(a,'V5F_RUNNING',stage='PULL_IQ',active=key,bundles_done=len(done),bundles_ready=len(keys),source_status=last_source.get('status'))
                x,folder=pull(a,key);run_iq_year(a,db,key,x,folder);done.add(key)
                if len(done)%20==0:iq_report(a)
                # Prioritize current national year surveys before the expensive full history.
                if int(key[3:])==2015:history_uf(a,db,key[:2],done)
            if len(done)!=last_report:iq_report(a);last_report=len(done)
            for u in UF:
                guard(a)
                if last_source.get('run_id')==a.run_id and last_source.get('status') in ('V5F_COMPLETE','V5F_BUDGET_STOP','V5F_FAILED'):history_uf(a,db,u,done)
            if last_source.get('run_id')==a.run_id and last_source.get('status') in ('V5F_COMPLETE','V5F_BUDGET_STOP','V5F_FAILED'):
                # A second inventory avoids missing a late atomic release.
                keys2,s2=source_remote(a)
                if s2.get('run_id')==a.run_id and set(keys2)<=done:
                    status(a,'V5F_COMPLETE' if s2.get('status')=='V5F_COMPLETE' else 'V5F_PARTIAL_SOURCE',stage='IQ_DONE',bundles_done=len(done),source_status=s2.get('status'),production_ready=False);break
            status(a,'V5F_RUNNING',stage='WAIT_SOURCE_BUNDLE',bundles_done=len(done),bundles_ready=len(keys),source_status=last_source.get('status'))
            time.sleep(60)
    finally:iq_report(a);db.close()

def contract(a):
    atomic(a.output/'contrato_iq_pid.json',dict(version='V5F',scope='ADMINISTRATIVE_POTENTIAL_AND_OBSERVED_IQ_ONLY',
        provenance=['ORIGINAL','C','M','G','S','U'],status='production_not_changed',
        keys='ref = existing R_ SHA256(namespace + CNSPCN source token); private, UF scope; not anonymization',
        original='expected format only, not validated person',c='exact local source UF=management UF/auth/competence, unique raw valid-format token, no observed sex conflict, all APAC subtypes present; potential only',
        iq_axes={'q_autorizacao_obs':'1 - conflicting evaluated APAC rows / evaluated APAC rows; source complete only',
                 'q_sexo_obs':'known sex coverage if no conflict, zero if both sexes; incompatible coding may be source error',
                 'q_temporal_obs':'1 if birth-year/month interval intersection compatible across >=2 observed months; 0 if conflict; NULL without evidence',
                 'q_documentacao_obs':'fraction APAC records with evaluated key, known sex, age and compatible competence'},
        radar='(q1*q2+q2*q3+q3*q4+q4*q1)/4 only when all four observed',
        geometric='fourth root of product, only all observed',minimum='min critical axes only all observed',
        iq_obs95='radar > .95 and minimum >= .95, NOT probability; no imputation of missing dimensions',
        full_iq='Six-axis formula implemented: p_vinculo, p_pureza_cluster, 1-p_fragmentacao, q_temporal_obs, q_clinica_obs, q_discriminacao_obs; NULL until calibrated/available. For G, use separately validated cluster-membership confidence rather than historical-match probability.',
        continuity='same UF historical membership on original-format tokens only; no proof of new person or fragmentation',
        pcdt='exact CID mapping 674 codes/137 protocols, OUTRO not a clinical classification; onco CID3 descriptive',
        pa='2025–26 only 0604/0304 denominator all matching procedure physical rows; recovery only P/S; all local APAC subtypes present, no cross-UF assumption',
        coverage='all observed physical rows; missing source months separately listed; IQ candidate not released for studies',
        source_split='source profiles and counts from bureta to pipeta only; no individual content to bequer/Git/archives',
        validation='no independent TEST reads; historical membership retrospective, not transported model calibration',
        production_gate='row-level native source key reconciliation, QC, versioned outputs, independent calibration for probabilities, approval'))

def pack(a):
    names=['status.json','manifest.json','contrato_iq_pid.json','uf_ano.tsv','uf_comp.tsv','competencias.tsv','disponibilidade_ano.tsv',
           'pcdt_ano.tsv','onco_cid3_ano.tsv','v5e_status.json','v5e_pcdt.tsv','iq_pcdt_ano.tsv','iq_uf_ano.tsv','iq_onco_cid3.tsv','prevalencia_historica.tsv']
    fs=[a.output/k for k in names if (a.output/k).is_file()]
    need(fs,'no aggregate reports')
    temp=a.archive.with_suffix('.tmp')
    def build(files):
        with tarfile.open(temp,'w:gz') as t:
            for p in files:need(not p.is_symlink(),'report symlink');t.add(p,arcname=p.name,recursive=False)
    build(fs)
    if temp.stat().st_size>10*1024**2:
        # Keep most recent PCDT/oncology rows if large; full reports remain on host.
        summ=[]
        for name in ('pcdt_ano.tsv','onco_cid3_ano.tsv','iq_pcdt_ano.tsv','iq_onco_cid3.tsv','prevalencia_historica.tsv'):
            p=a.output/name
            if p in fs:
                z=a.output/('recente_'+name)
                with p.open() as f:
                    rows0=csv.DictReader(f,delimiter='\t');fields=rows0.fieldnames
                    tsv(z,[r for r in rows0 if r.get('ano','')>='2024'],fields)
                fs.remove(p);summ.append(z)
        fs+=summ;atomic(a.output/'exportacao.json',dict(scope='RECENT_SUMMARY',full_reports_local=True));fs.append(a.output/'exportacao.json');build(fs)
        if temp.stat().st_size>10*1024**2:
            fs=[p for p in fs if p.name not in ('iq_onco_cid3.tsv','recente_iq_onco_cid3.tsv','recente_onco_cid3_ano.tsv','competencias.tsv','uf_comp.tsv')]
            build(fs)
    os.replace(temp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)

def selftest(a):
    db=con(a);make_map(db,{'M059':'012_ARU','C500':'ONCO_TEST'})
    need(db.execute('SELECT '+iq_expr(('1.0',)*6,'')).fetchone()==(1.,1.,1.),'six-axis index')
    need(db.execute('SELECT '+iq_expr(('1.0',)*5+('NULL::DOUBLE',),'')).fetchone()==(None,None,None),'six-axis abstention')
    root=private(a.output/'fixture');inv=defaultdict(list)
    for c in ('202501','202502'):
        for s in SUBS:
            f=root/f'{s}_{c}.parquet'
            # A single reference with consistent age; one missing row recovered, one conflicting source.
            vals=f"('123456789123456','123','{c}','520001','M059','0604010001','F','65'),('','123','{c}','520001','M059','0604010001','F','65')"
            if s!='AM':vals=f"('234567891234567','456','{c}','520001','C500','0304010001','M','60')"
            copy(db,f,f"SELECT * FROM (VALUES {vals}) t(ap_cnspcn,ap_autoriz,ap_cmp,ap_gestao,ap_cidpri,ap_pripal,ap_sexo,ap_idade)")
            inv[s,'GO',c]=[st(f)]
        f=root/f'PA_{c}.parquet'
        copy(db,f,f"""SELECT * FROM (VALUES ('123','{c}','520001','M059','0604010001','F','65','P'),('456','{c}','520001','C500','0304010001','M','60','S'),('123','{c}','520001','M059','0604010001','M','65','P'),('123','{c}','520001','M059','0604010001','F','65','B')) t(pa_autoriz,pa_cmp,pa_gestao,pa_cidpri,pa_proc_id,pa_sexo,pa_idade,pa_docorig)""")
        inv['PA','GO',c]=[st(f)]
    xs=[classify_month(a,db,inv,'GO',c,compare=False) for c in ('202501','202502')]
    for z in xs:
        need(sum(r['recuperaveis_c'] for r in z['counts'] if r['sub']=='AM')==1,'C recovery')
        need(sum(r['recuperaveis_c'] for r in z['counts'] if r['sub']=='PA')==2,'PA recovery / contradiction / doc veto')
    profiles=pq([z['profile'][0] for z in xs]);table(db,'testiq',iq_sql(profiles))
    z=query(db,'SELECT * FROM testiq');need(len(z)==2 and all(r['iq_pid_radar_obs']==1 and r['p_vinculo'] is None for r in z),'IQ normalized / no probability')
    rows0=iq_roll(db,profiles,'testiq',[r for x in xs for r in x['counts']],'GO','TEST','2025')
    need(sum(r['iq_obs95'] for r in rows0 if r['sub']=='PA')==4,'IQ PA denominator')
    # Only one month: no forced temporal confidence; conflicting ages veto; null remains null.
    for z in query(db,iq_sql(pq([xs[0]['profile'][0]]))):need(z['iq_pid_radar_obs'] is None,'missing dimension')
    need(classify_month(a,db,inv,'GO','202501',compare=False)==xs[0],'checkpoint replay')
    # No C with incomplete APAC or conflicting CNS; apply observed temporal conflict veto.
    c='202503';f=root/'AM_missing.parquet'
    copy(db,f,"SELECT * FROM (VALUES ('123456789123456','123','202503','520001','M059','0604010001','F','90'),('','123','202503','520001','M059','0604010001','F','90')) t(ap_cnspcn,ap_autoriz,ap_cmp,ap_gestao,ap_cidpri,ap_pripal,ap_sexo,ap_idade)")
    inv['AM','GO',c]=[st(f)]
    x=classify_month(a,db,inv,'GO',c,compare=False);need(sum(r['recuperaveis_c'] for r in x['counts'])==0,'incomplete APAC veto')
    pp=pq([xs[0]['profile'][0],x['profile'][0]]);need(any(r['q_temporal_obs']==0 for r in query(db,iq_sql(pp))),'age conflict')
    private(a.output/'ready');private(a.output/'bundles')
    make_bundle(a,db,'GO','2025')
    z=rd(a.output/'ready'/'GO_2025.json');folder=a.output/'bundles'/'GO_2025'
    need(all(h(folder/k)==v['sha256'] for k,v in z['files'].items()),'bundle integrity')
    run_iq_year(a,db,'GO_2025',z,folder);iq_report(a);report_source(a,inv);contract(a)
    a.archive=a.output/'fixture_export.tar.gz';pack(a)
    with tarfile.open(a.archive) as t:need(all('/' not in n and not n.endswith('.parquet') for n in t.getnames()),'aggregate only')
    db.close();log('SELFTEST_OK V5F: physical conservation, C and PA veto, observed radar, missing dimensions, age conflict, replay, bundle and aggregate export')
def main():
    os.umask(0o077);p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('source','iq','self-test','pack'));p.add_argument('--output',required=True,type=Path)
    p.add_argument('--mapping',type=Path,default=Path(__file__).with_name('pcdt_cid_20260704.json'))
    p.add_argument('--budget-min',type=int,default=480);p.add_argument('--memory',default='12GB');p.add_argument('--threads',type=int,default=2)
    p.add_argument('--max-rss-gib',type=int,default=23);p.add_argument('--remote',default='/var/tmp/erlen_v5f_bureta_ferre')
    p.add_argument('--archive',type=Path);p.add_argument('--run-id',default='manual');a=p.parse_args();a.start=time.monotonic();a.progress={};a.output=private(a.output);private(a.output/'private')
    if a.mode=='pack':pack(a);return
    if a.mode=='self-test':selftest(a);return
    host=os.uname().nodename.split('.')[0];need((host,a.mode) in (('bureta','source'),('pipeta','iq')),'host assignment')
    need(h(a.mapping)==MAP_SHA,'PCDT mapping pin');need(1<=a.threads<=(4 if a.mode=='source' else 2),'thread cap')
    status(a,'V5F_RUNNING',stage='PREFLIGHT');contract(a)
    try:
        if a.mode=='source':source(a)
        else:iq(a)
    except (Stop,KeyboardInterrupt) as e:
        status(a,'V5F_BUDGET_STOP',reason=str(e));raise SystemExit(75)
    except Exception as e:
        status(a,'V5F_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
