#!/usr/bin/env python3
"""V5K: census audit against original APAC/PA, descriptive catalogue,
versioned private Parquet sidecar candidate. No writes to production or TEST."""
import argparse,csv,datetime,hashlib,html,io,json,os,re,shutil,tarfile,tempfile,time
from collections import defaultdict,Counter
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
from pathlib import Path
os.umask(0o077)
RUN='20270101_v5k'
J_RUN='20270101_v5j'
J=Path('/dados/abertos/suslabx/staging/erlen_pid')/J_RUN
OUT=J.parent/RUN
PIP=Path('/var/tmp/erlen_v5k_pipeta_ferre')
H=Path('/var/tmp/erlen_v5h_bureta_ferre')
I_RUN='20261231_172708'
RUNS={'V5G':'20261230_211045','V5H':'20261231_121004'}
H_PIN='d240d5331114a5afa954d7d2d484c00ea146a4ecd209f54bee959901a8d0265f'
PLAN_SHA='b158816a3c3ccd3a38ed736f0cda19545b6ac9b01cb9365bba1e1de7fe4c6797'
TOTAL=1016636256
UF=dict(zip('RO AC AM RR PA AP TO MA PI CE RN PB PE AL SE BA MG ES RJ SP PR SC RS MS MT GO DF'.split(),
            '11 12 13 14 15 16 17 21 22 23 24 25 26 27 28 29 31 32 33 35 41 42 43 50 51 52 53'.split()))
RAW='[0-9âäÇüé'+chr(127)+'|{}~]{15}'
KEY=('uf','ano','sub','pcdt','procgrp')
MET=('registros','originais','recuperaveis_c','episodios_s','isolados_u','candidatos_m','candidatos_g')
AUD=MET+('original_correto','c_correto','erros')
URL='https://dev.labx.ia.br/erlen-pid/'
def need(x,msg):
    if not x:raise RuntimeError(msg)
def now():return datetime.datetime.now().astimezone().isoformat()
def rd(p):return json.loads(Path(p).read_text())
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        for block in iter(lambda:f.read(4<<20),b''):h.update(block)
    return h.hexdigest()
def stat(p):
    s=Path(p).stat();return [str(p),s.st_size,s.st_mtime_ns]
def private(p):
    p=Path(p);p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(p.is_dir() and not p.is_symlink() and p.stat().st_uid==os.getuid() and not p.stat().st_mode&0o077,'private directory required')
    return p
def atomic(p,x):
    p=Path(p);t=p.with_name(p.name+'.tmp');t.write_text(json.dumps(x,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n');os.replace(t,p)
def write_tsv(p,rows,fields):
    t=p.with_suffix('.tmp')
    with t.open('w',newline='') as f:
        w=csv.DictWriter(f,fields,delimiter='\t');w.writeheader();w.writerows(rows)
    os.replace(t,p)
def tsv_rows(p):
    with open(p,newline='') as f:yield from csv.DictReader(f,delimiter='\t')
def status(a,s,**kw):
    atomic(a.output/(a.mode+'_status.json'),dict(status=s,run_id=RUN,updated=now(),algorithm='V5K audit; PID V5G+V5H; IQ V5I.1',data_edition=RUNS,quality_edition=I_RUN,parent_run=J_RUN,plan_sha=PLAN_SHA,production_ready=False,production_assignments=0,test_consumed=False,independent_test_required=True,monitor_url=URL,**kw))
def q(x):return "'"+str(x).replace("'","''")+"'"
def pq(p):return 'read_parquet('+q(p)+',hive_partitioning=false)'
def exists_guard(a):
    return time.time()<a.deadline-180
def resource_guard(a):
    av=int(re.search(r'^MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text(),re.M).group(1))
    return av>=5*1024**2 and shutil.disk_usage(a.spill).free>=120*10**9
def rows(db,sql):
    c=db.execute(sql);ks=[z[0] for z in c.description];return [dict(zip(ks,z)) for z in c.fetchall()]
def table(db,n,sql):db.execute('CREATE OR REPLACE TEMP TABLE '+n+' AS '+sql)
def conn(a,i):
    import duckdb
    d=duckdb.connect();p=private(a.spill/str(i))
    for s in ('SET threads='+str(a.threads),'SET memory_limit='+q(a.memory),'SET temp_directory='+q(p),"SET max_temp_directory_size='70GB'","SET preserve_insertion_order=false"):
        d.execute(s)
    return d
def gate_j(j):
    plan=rd(j/'stage_plan.json');need(sha(j/'stage_plan.json')==PLAN_SHA and plan['run_id']==J_RUN and plan['rows']==TOTAL,'V5J plan mismatch')
    pg=rd(j/'pg_status.json');lr=rd(j/'LEDGER_READY.json');rv=rd(j/'STAGING_REVIEW.json');qc=rd(j/'QC_READY.json');vs=rd(j/'verify_qc_status.json')
    need(all(x['run_id']==J_RUN for x in (pg,lr,rv,qc,vs)),'wrong source edition')
    need(pg['status']=='PG_COMPLETE' and pg['planned']==pg['completed']==pg['ok']==23531 and pg['divergent']==pg['unverified']==0 and not pg['services_failed'] and pg['plan_sha']==PLAN_SHA,'PG reconciliation')
    need(lr['plan_sha']==PLAN_SHA and lr['rows']==TOTAL and lr['ready_for_review'] and rv['review_ready'] and qc['files']==128 and vs['status']=='QC_TRANSFER_VERIFIED','V5J not ready')
    need(not pg['test_consumed'] and not rv['production_ready'],'unexpected source state')
    return plan
def stage_item(j,rel,artifact):
    p=j/rel;mark=rd(j/'checkpoints'/(hashlib.sha256(rel.encode()).hexdigest()+'.json'))
    need(p.resolve().is_relative_to(j.resolve()) and mark['path']==rel and mark['src']==artifact and mark['dst']==stat(p),'stage checkpoint mismatch')
    need(sha(p)==mark['sha256'],'stage SHA mismatch')
    return dict(path=rel,bytes=mark['dst'][1],mtime_ns=mark['dst'][2],sha256=mark['sha256'],rows=mark['rows'])
def valid(x):return f"coalesce(regexp_full_match({x},{q(RAW)}) AND length(replace({x},left({x},1),''))>0 AND left({x},2)<>'99',false)"
def absent(x):return f"({x} IS NULL OR {x}='' OR regexp_full_match({x},'0+'))"
def sx(x):return f"CASE upper({x}) WHEN 'M' THEN 1 WHEN '1' THEN 1 WHEN 'F' THEN 2 WHEN '2' THEN 2 ELSE 0 END"
def proc(x):return f"CASE WHEN regexp_full_match({x},'[0-9]{{1,10}}') THEN left(lpad({x},10,'0'),4) ELSE 'INVALIDO' END"
def project(db,fs,root,sub,uf,c):
    pfx='pa' if sub=='PA' else 'ap'
    names={'auth':pfx+'_autoriz','cmp':pfx+'_cmp','gestao':pfx+'_gestao','sex':pfx+'_sexo','proc': 'pa_proc_id' if sub=='PA' else 'ap_pripal'}
    names['doc' if sub=='PA' else 'raw']='pa_docorig' if sub=='PA' else 'ap_cnspcn'
    out=[]
    for path in fs:
        p=root/path;need(p.resolve().is_relative_to(root.resolve()),'raw path outside snapshot')
        cs={x[0].lower() for x in db.execute('DESCRIBE SELECT * FROM '+pq(p)).fetchall()}
        required=({'pa_proc_id','pa_autoriz','pa_gestao','pa_cmp','pa_docorig'} if sub=='PA' else {'ap_cnspcn'})
        need(required<=cs,'required source schema')
        select=','.join(('trim(cast("'+v+'" AS VARCHAR))' if v in cs else 'NULL::VARCHAR')+' "'+k+'"' for k,v in names.items())
        identity='am:row:v5a:' if sub=='AM' else sub.lower()+':row:v5g:'
        out.append(f"""SELECT {q(sub)} sub,{q(path)} source_file,file_row_number::BIGINT source_row,
           sha256({q(identity)}||{q(path)}||':'||file_row_number::VARCHAR) row_id,{select}
           FROM read_parquet({q(p)},hive_partitioning=false,file_row_number=true)""")
    if not out:return None
    raw="'x'" if sub=='PA' else 'raw';doc='doc' if sub=='PA' else 'NULL::VARCHAR doc'
    expr=f"regexp_full_match(auth,'[0-9]{{1,15}}') AND regexp_matches(auth,'[1-9]') AND gestor={q(UF[uf])} AND cmp={q(c)}"
    if sub=='PA':expr+=" AND doc IN ('P','S')"
    return f"""SELECT *,coalesce({expr},false) key_ok FROM (
       SELECT sub,source_file,source_row,row_id,auth,cmp,CASE WHEN regexp_full_match(gestao,'[0-9]{{6,7}}') THEN left(gestao,2) END gestor,
       {raw} raw,{doc},{sx('sex')} sx,{proc('proc')} procgrp FROM ({' UNION ALL '.join(out)})
       ) p """+(" WHERE procgrp IN ('0604','0304')" if sub=='PA' else '')
def expected(db,root,fs,uf,c):
    ap=[project(db,fs[s],root,s,uf,c) for s in ('AM','AQ','AR') if fs.get(s)]
    empty="""SELECT NULL::VARCHAR sub,NULL::VARCHAR source_file,NULL::BIGINT source_row,NULL::VARCHAR row_id,NULL::VARCHAR auth,NULL::VARCHAR cmp,NULL::VARCHAR gestor,NULL::VARCHAR raw,NULL::VARCHAR doc,NULL::INTEGER sx,NULL::VARCHAR procgrp,false key_ok WHERE false"""
    table(db,'ap0',' UNION ALL '.join(ap) if ap else empty)
    table(db,'ap1',f"""SELECT *,{absent('raw')} missing_raw,{valid('raw')} valid_raw,
          CASE WHEN {valid('raw')} THEN 'R_'||sha256('sia:ap_cnspcn:raw:v1:'||raw) END own_ref FROM ap0""")
    table(db,'keys',"""SELECT gestor,auth,cmp,count(DISTINCT raw) FILTER(WHERE NOT missing_raw) nraw,min(own_ref) own_ref,bit_or(sx) sm,
         count(*) FILTER(WHERE sub='AM' AND procgrp='0604') a0604,count(*) FILTER(WHERE sub IN ('AQ','AR') AND procgrp='0304') a0304 FROM ap1 WHERE key_ok GROUP BY ALL""")
    complete='true' if all(fs.get(s) for s in ('AM','AQ','AR')) else 'false'
    cond=f"{complete} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3"
    ap_exp=f"""SELECT a.sub,a.source_file,a.source_row,a.row_id,a.procgrp,
        CASE WHEN a.valid_raw THEN 'ORIGINAL' WHEN {cond} THEN 'C' ELSE NULL END expected_admin,
        CASE WHEN a.valid_raw THEN a.own_ref WHEN {cond} THEN k.own_ref END expected_pid,
        a.key_ok AND {complete} key_eval,coalesce(k.nraw>1 OR k.sm=3,false) conflict,
        a.missing_raw,(NOT a.missing_raw AND NOT a.valid_raw) invalid_raw
        FROM ap1 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp"""
    pa=project(db,fs['PA'],root,'PA',uf,c) if fs.get('PA') else empty
    table(db,'pa0',pa)
    cond=f"""{complete} AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3
        AND (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND ((a.procgrp='0604' AND k.a0604>0) OR (a.procgrp='0304' AND k.a0304>0))"""
    pa_exp=f"""SELECT a.sub,a.source_file,a.source_row,a.row_id,a.procgrp,
       CASE WHEN {cond} THEN 'C' END expected_admin,CASE WHEN {cond} THEN k.own_ref END expected_pid,
       a.key_ok AND {complete} key_eval,coalesce(k.nraw>1 OR k.sm=3 OR (a.sx>0 AND k.sm>0 AND a.sx<>k.sm),false) conflict,
       false missing_raw,false invalid_raw FROM pa0 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp"""
    table(db,'expected',ap_exp+' UNION ALL '+pa_exp)
def audit_sql(uf,c):
    # Recompute actual administrative decision, not just compare counts.
    # M/G are labels only; this checks segregation, not statistical accuracy.
    return f"""WITH joined AS (
      SELECT coalesce(l.sub,e.sub) sub,coalesce(l.procgrp,e.procgrp) procgrp,coalesce(l.pcdt,'SEM_PCDT') pcdt,
       l.classe_base b,l.classe_experimental x,l.source_file IS NOT NULL found_l,e.source_file IS NOT NULL found_e,
       coalesce(e.expected_admin='ORIGINAL' AND l.classe_base='ORIGINAL' AND e.expected_pid=l.pid_base,false) oc,
       coalesce(e.expected_admin='C' AND l.classe_base='C' AND e.expected_pid=l.pid_base,false) cc,
       (l.source_file IS NULL OR e.source_file IS NULL OR l.uf IS DISTINCT FROM {q(uf)}
        OR l.competencia IS DISTINCT FROM {q(c)} OR l.row_id IS DISTINCT FROM e.row_id
        OR l.sub IS DISTINCT FROM e.sub OR l.procgrp IS DISTINCT FROM e.procgrp
        OR l.chave_avaliada IS DISTINCT FROM e.key_eval OR l.conflito_chave IS DISTINCT FROM e.conflict
        OR l.cnspcn_ausente IS DISTINCT FROM e.missing_raw OR l.formato_outro IS DISTINCT FROM e.invalid_raw
        OR (CASE WHEN l.classe_base IN ('ORIGINAL','C') THEN l.classe_base END) IS DISTINCT FROM e.expected_admin
        OR (e.expected_admin IS NOT NULL AND l.pid_base IS DISTINCT FROM e.expected_pid)
        OR l.classe_base IS NULL OR l.classe_base NOT IN ('ORIGINAL','C','S','U') OR l.pid_base IS NULL
        OR l.classe_experimental IS NULL OR l.pid_experimental IS NULL
        OR (l.classe_experimental NOT IN ('M','G') AND (l.classe_experimental IS DISTINCT FROM l.classe_base OR l.pid_experimental IS DISTINCT FROM l.pid_base))
        OR (l.classe_experimental IN ('M','G') AND (l.classe_base NOT IN ('S','U') OR NOT l.chave_avaliada OR l.conflito_chave
              OR (l.classe_experimental='M' AND NOT starts_with(l.pid_experimental,'R_'))
              OR (l.classe_experimental='G' AND NOT starts_with(l.pid_experimental,'G_'))))
        ) bad
       FROM expected e FULL OUTER JOIN ledger l ON e.source_file=l.source_file AND e.source_row=l.source_row)
      SELECT {q(uf)} uf,{q(c[:4])} ano,{q(c)} comp,sub,pcdt,procgrp,count(*) FILTER(WHERE found_l)::BIGINT registros,
       count(*) FILTER(WHERE b='ORIGINAL')::BIGINT originais,count(*) FILTER(WHERE b='C')::BIGINT recuperaveis_c,
       count(*) FILTER(WHERE b='S')::BIGINT episodios_s,count(*) FILTER(WHERE b='U')::BIGINT isolados_u,
       count(*) FILTER(WHERE x='M')::BIGINT candidatos_m,count(*) FILTER(WHERE x='G')::BIGINT candidatos_g,
       count(*) FILTER(WHERE oc)::BIGINT original_correto,count(*) FILTER(WHERE cc)::BIGINT c_correto,
       count(*) FILTER(WHERE bad)::BIGINT erros FROM joined GROUP BY ALL"""
def audit_unit(a,db,unit,root):
    uf,c=unit['uf'],unit['comp'];marker=a.output/'audit_checkpoints'/f'{uf}_{c}.json'
    fp=hashlib.sha256(json.dumps(unit,sort_keys=True).encode()).hexdigest()
    if marker.exists():
        v=rd(marker);need(v['fp']==fp and v['code']==sha(__file__),'resume mismatch')
        for r in v['files']:
            p=a.j/r['path'];need(p.stat().st_size==r['bytes'] and p.stat().st_mtime_ns==r['mtime_ns'],'staged file changed since receipt')
        for path,meta in v['raw']:
            need(stat(root/path)==meta,'source changed since receipt')
        return v
    # Source inventory is pinned by V5H's original checkpoint, not new discovery.
    hm=rd(H/'private/month'/uf/c/'done.json')
    need(hm['fp']['code']==H_PIN and hm['fp']['uf']==uf and hm['fp']['comp']==c,'wrong historical checkpoint')
    fs=unit['sources'];raw=[]
    for sub in ('AM','AQ','AR','PA'):
        ds=hm['fp']['sources'][sub];rel=[str(Path(x[0]).relative_to(root)) for x in ds]
        need(sorted(rel)==sorted(fs.get(sub,[])),'original source list changed')
        for path,meta in zip(rel,ds):
            need(stat(root/path)==meta,'original source changed');raw.append([path,meta])
    files=[];led=[]
    for r in unit['ledgers']:
        rel=f"ledger/uf={uf}/competencia={c}/{r['sub']}.parquet"
        files.append(stage_item(a.j,rel,r['artifact']))
        led.append('SELECT * FROM '+pq(a.j/rel))
    need(led,'empty ledger')
    table(db,'ledger',' UNION ALL '.join(led))
    expected(db,root,fs,uf,c)
    nr,nu=db.execute('SELECT count(*),count(DISTINCT (source_file,source_row)) FROM ledger').fetchone()
    ne=db.execute('SELECT count(*) FROM expected').fetchone()[0]
    rr=rows(db,audit_sql(uf,c))
    for path,meta in raw:need(stat(root/path)==meta,'source changed during audit')
    need(nr==nu==ne==sum(r['rows'] for r in unit['ledgers'])==sum(r['registros'] for r in rr),'row conservation or duplicate physical key')
    need(all(r['registros']==sum(r[k] for k in ('originais','recuperaveis_c','episodios_s','isolados_u')) for r in rr),'base class conservation')
    v=dict(fp=fp,code=sha(__file__),uf=uf,comp=c,files=files,raw=raw,counts=rr)
    atomic(marker,v);return v
def audit(a):
    plan=gate_j(a.j);root=Path(plan['source']);pg=rd(a.j/'pg_plan.json')
    need(pg['plan_sha']==PLAN_SHA and pg['run_id']==J_RUN,'PG plan edition')
    us={}
    for r in plan['ledgers']:
        k=(r['uf'],r['comp']);us.setdefault(k,dict(uf=k[0],comp=k[1],sources={},ledgers=[]))['ledgers'].append(r)
    for r in pg['jobs']:
        k=(r['uf'],r['comp'])
        need(k in us,'source without ledger')
        need(r['sub'] not in us[k]['sources'],'duplicate source unit')
        us[k]['sources'][r['sub']]=r['files']
    private(a.output/'audit_checkpoints');private(a.spill)
    # Recent units first; largest within each month first. Each worker owns its DB.
    units=sorted(us.values(),key=lambda r:(-int(r['comp']),-sum(x['rows'] for x in r['ledgers']),r['uf']))
    code=sha(__file__)
    done=0;tot=Counter();agg=defaultdict(Counter)
    def update(v):
        nonlocal done
        for r in v['counts']:
            k=tuple(r[x] for x in KEY)
            for col in AUD:agg[k][col]+=r[col];tot[col]+=r[col]
        done+=1
    def report(s):
        status(a,s,completed=done,planned=len(units),totals=dict(tot),code_sha=code)
        print(s,done,'/',len(units),'rows',tot['registros'],'errors',tot['erros'],flush=True)
    # Validate and reuse completed units before scheduling any new work.
    todo=[]
    for u in units:
        p=a.output/'audit_checkpoints'/f"{u['uf']}_{u['comp']}.json"
        if p.exists():update(audit_unit(a,None,u,root))
        else:todo.append(u)
    report('AUDIT_RUNNING')
    # Sequential batches of at most N independent physical partitions.
    def work(i,batch):
        db=conn(a,i)
        try:return [audit_unit(a,db,u,root) for u in batch]
        finally:db.close()
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        ix=0;pending={}
        while ix<len(todo) or pending:
            while ix<len(todo) and len(pending)<a.workers and exists_guard(a) and resource_guard(a):
                slot=next(i for i in range(a.workers) if i not in pending.values())
                f=ex.submit(work,slot,todo[ix:ix+1]);pending[f]=slot;ix+=1
            if not pending:break
            ready,_=wait(pending,timeout=30,return_when=FIRST_COMPLETED)
            for f in ready:
                pending.pop(f)
                for v in f.result():update(v)
            if ready and (done%25<len(ready) or done==len(units)):report('AUDIT_RUNNING')
    # Monthly detail retains exact units; keep local, export compact annual catalogue.
    monthly=(r for m in sorted((a.output/'audit_checkpoints').glob('*.json')) for r in rd(m)['counts'])
    write_tsv(a.output/'auditoria_pcdt_mensal.tsv',monthly,('uf','ano','comp','sub','pcdt','procgrp')+AUD)
    result=[dict(zip(KEY,k),**dict(v)) for k,v in sorted(agg.items())]
    write_tsv(a.output/'auditoria_pcdt_ano.tsv',result,KEY+AUD)
    report('AUDIT_COMPLETE' if done==len(units) and tot['registros']==TOTAL and tot['erros']==0 and tot['original_correto']==tot['originais'] and tot['c_correto']==tot['recuperaveis_c'] else ('AUDIT_REVIEW_REQUIRED' if done==len(units) else 'AUDIT_PARTIAL'))
    return 0 if rd(a.output/'audit_status.json')['status']=='AUDIT_COMPLETE' else 75
def trows(t,name):
    with io.TextIOWrapper(t.extractfile(name)) as f:yield from csv.DictReader(f,delimiter='\t')
def key(r):return tuple(r[k] for k in KEY)
def pct(x,n):return round(100*x/n,6) if n else None
def load_catalog(home,total):
    refs={};iq={};hashes={}
    # Aggregate-only exports, no raw records and no independent TEST.
    for v,run in RUNS.items():
        p=home/f'pid_{v.lower()}_pipeta_{run}_resultados.tar.gz'
        hashes[p.name]=sha(p)
        with tarfile.open(p) as t:
            s=json.load(t.extractfile('status.json'))
            need(s['run_id']==run and s['status']==v+'_COMPLETE' and s['test_consumed'] is False,'IQ source edition')
            for r in trows(t,'iq_pcdt_ano.tsv'):
                if r['escopo']!='UF_ANO':continue
                k=key(r);need(k not in iq,'overlapping G/H annual IQ')
                iq[k]=r
    p=home/f'pid_v5i1_pipeta_{I_RUN}_iq_resultados.tar.gz';hashes[p.name]=sha(p)
    with tarfile.open(p) as t:
        s=json.load(t.extractfile('status.json'));need(s['run_id']==I_RUN and s['stage']=='I2_COMPLETE' and s['test_consumed'] is False,'I2 incomplete')
        for r in trows(t,'triagem_coortes.tsv'):
            if r['escopo']!='ANUAL_NACIONAL':continue
            k=key(r);need(k not in refs,'duplicate reference stratum');refs[k]=r
    need(set(iq)==set(refs) and sum(int(r['registros']) for r in refs.values())==total,'catalogue conservation')
    out=[]
    for k,r in sorted(refs.items()):
        x=iq[k];n=int(r['registros']);o=int(r['originais']);c=int(r['recuperaveis_C'])
        need((n,o,c)==tuple(int(x[z]) for z in ('registros','originais','recuperaveis_c')),'IQ/reference denominator mismatch')
        need(n==o+c+int(x['episodios_s'])+int(x['isolados_u']),'base denominator mismatch')
        v={z:int(x[z]) for z in MET}
        cs=int(r['original_consistente']) if r['original_consistente']!='' else None
        ev=int(r['original_avaliado']) if r['original_avaliado']!='' else None
        need((ev is None and r['sub']=='PA') or ev==o,'original QC denominator mismatch')
        good=int(x['iq_admin_obs95']);evaluated=int(x['iq_admin_avaliado']);conf=int(x['iq_admin_conflito'])
        need(0<=good<=evaluated<=o+c and (cs is None or 0<=cs<=o),'QC range')
        out.append(dict(zip(KEY,k),**v,original_avaliado=ev,original_consistente=cs,iq_admin_avaliado=evaluated,iq_admin_obs95=good,iq_admin_conflito=conf,
             pct_admin=pct(o+c,n),pct_original_consistente=pct(cs,n) if cs is not None else None,pct_iq_admin_obs95=pct(good,n),
             triagem_original=r['triagem'],homologado=False))
    return out,hashes
CAT_EXTRA=('original_avaliado','original_consistente','iq_admin_avaliado','iq_admin_obs95','iq_admin_conflito','pct_admin','pct_original_consistente','pct_iq_admin_obs95','triagem_original','homologado')
def catalog(a):
    status(a,'CATALOG_RUNNING')
    data,hashes=load_catalog(Path.home(),TOTAL)
    write_tsv(a.output/'catalogo_preliminar.tsv',data,KEY+MET+CAT_EXTRA)
    # Verify the full V5J quality export still present on Pipeta.
    p=Path('/var/tmp/erlen_v5j_pipeta_ferre/quality_v5i1')
    m=rd(p/'manifest.json')
    need(m['run_id']==J_RUN and m['source_run']==I_RUN and len(m['files'])==128,'QC manifest edition')
    n=0
    for r in m['files']:
        if not exists_guard(a):status(a,'CATALOG_PARTIAL',quality_files=n);return 75
        f=p/r['path'];need(f.resolve().is_relative_to(p.resolve()) and f.stat().st_size==r['bytes'] and sha(f)==r['sha256'],'QC original checksum')
        n+=1
        if n%16==0:status(a,'CATALOG_RUNNING',quality_files=n,planned=128)
    status(a,'CATALOG_COMPLETE',strata=len(data),rows=sum(r['registros'] for r in data),files_sha=hashes,quality_files=n,quality_manifest_sha=sha(p/'manifest.json'),catalog_sha=sha(a.output/'catalogo_preliminar.tsv'))
    return 0
def summarize(data):
    agg=defaultdict(Counter)
    for r in data:
        for k in ((r['ano'],r['sub'],r['procgrp'] if r['sub']=='PA' else 'ALL'),):
            a=agg[k];a['registros']+=r['registros'];a['admin']+=r['originais']+r['recuperaveis_c'];a['iq95']+=r['iq_admin_obs95'];a['estratos']+=1;a['estratos_prioridade']+=r['triagem_v5k'].startswith('PRIORIDADE')
    return [dict(zip(('ano','sub','procgrp'),k),**v,pct_admin=pct(v['admin'],v['registros']),pct_iq95=pct(v['iq95'],v['registros'])) for k,v in sorted(agg.items(),reverse=True)]
def finalize(a):
    plan=gate_j(a.j);au=rd(a.output/'audit_status.json');ca=rd(a.output/'catalog_status.json')
    need(au['status']=='AUDIT_COMPLETE' and au['totals']['registros']==TOTAL and au['totals']['erros']==0 and au['code_sha']==sha(__file__),'audit not complete')
    need(ca['status']=='CATALOG_COMPLETE' and ca['run_id']==RUN and ca['rows']==TOTAL and ca['quality_files']==128 and ca['quality_manifest_sha']==rd(a.j/'QC_READY.json')['sha256'],'catalogue or QC mismatch')
    p=a.output/'catalogo_preliminar.tsv';need(sha(p)==ca['catalog_sha'],'catalogue checksum')
    aud={key(r):r for r in tsv_rows(a.output/'auditoria_pcdt_ano.tsv')}
    data=[]
    for r in tsv_rows(p):
        k=key(r);need(k in aud,'missing audit stratum')
        ar=aud.pop(k)
        for col in MET:r[col]=int(r[col]);need(r[col]==int(ar[col]),'audit/catalogue stratum conservation')
        need(int(ar['erros'])==0 and int(ar['original_correto'])==r['originais'] and int(ar['c_correto'])==r['recuperaveis_c'],'unverified administrative row')
        for col in ('original_avaliado','original_consistente','iq_admin_avaliado','iq_admin_obs95','iq_admin_conflito'):
            r[col]=int(r[col]) if r[col]!='' else None
        n=r['registros'];o=r['original_consistente'];iq=r['iq_admin_obs95']
        # 80% is a coverage screen; not an estimate of precision or clinical suitability.
        r['triagem_v5k']=('PRIORIDADE_ORIGINAL_80' if o is not None and n and o/n>=.8 else
                          'PRIORIDADE_ADMIN_IQ_OBS_80' if n and iq/n>=.8 else
                          'REVISAR_IQ' if n and (r['originais']+r['recuperaveis_c'])/n>=.8 else 'COBERTURA_INSUFICIENTE')
        r['c_auditado']=int(ar['c_correto']);r['original_auditado']=int(ar['original_correto'])
        data.append(r)
    need(not aud and sum(r['registros'] for r in data)==TOTAL,'catalogue total')
    files=[]
    for m in sorted((a.output/'audit_checkpoints').glob('*.json')):
        z=rd(m);need(z['code']==sha(__file__),'receipt edition');files+=z['files']
        for f,meta in z['raw']:need(stat(Path(plan['source'])/f)==meta,'source changed since audit')
    need(len(files)==len(plan['ledgers']) and len(set(r['path'] for r in files))==len(files) and sum(r['rows'] for r in files)==TOTAL,'ledger receipt conservation')
    for r in files:
        p=a.j/r['path'];need(p.stat().st_size==r['bytes'] and p.stat().st_mtime_ns==r['mtime_ns'],'ledger changed since audit')
    for r in plan['quality']:
        if not exists_guard(a):status(a,'FINALIZE_PARTIAL');return 75
        rel=f"quality/{r['version']}/{r['key']}/clusters.parquet"
        files.append(stage_item(a.j,rel,r['artifact']))
    qm=rd(a.j/'quality_v5i1/manifest.json')
    need(sha(a.j/'quality_v5i1/manifest.json')==ca['quality_manifest_sha'],'QC local manifest mismatch')
    for r in qm['files']:
        if not exists_guard(a):status(a,'FINALIZE_PARTIAL');return 75
        p=a.j/'quality_v5i1'/r['path'];need(p.resolve().is_relative_to(a.j.resolve()) and p.stat().st_size==r['bytes'] and sha(p)==r['sha256'],'QC local file mismatch')
        files.append(dict(path=str(p.relative_to(a.j)),bytes=r['bytes'],mtime_ns=p.stat().st_mtime_ns,sha256=r['sha256'],rows=None))
    candidate=a.output/'candidate';tmp=private(a.output/'candidate.incoming')
    # Actual Parquets already persisted and verified in V5J; private manifest
    # references that immutable edition. No duplicate 106GB or overwrite.
    write_tsv(tmp/'catalogo_pcdt.tsv',data,KEY+MET+CAT_EXTRA+('triagem_v5k','c_auditado','original_auditado'))
    shutil.copyfile(a.j/'source_availability.tsv',tmp/'disponibilidade.tsv')
    sm=summarize(data);write_tsv(tmp/'resumo_ano.tsv',sm,tuple(sm[0]))
    tot=au['totals'];counts=Counter(r['triagem_v5k'] for r in data)
    manifest=dict(run_id=RUN,parent=J_RUN,source_plan_sha=PLAN_SHA,algorithm_code_sha=sha(__file__),data_edition=RUNS,quality_edition=I_RUN,rows=TOTAL,files=files,
         catalog_sha=sha(tmp/'catalogo_pcdt.tsv'),totals=tot,independent_test_required=True,test_consumed=False,
         production_ready=False,authorization_required=True,storage=str(a.j),storage_contract='READ_ONLY_VERSIONED_SIDECAR; retain V5J; verify manifest before activation',
         identity_contract='ORIGINAL/C only in admin candidate; M/G segregated opt-in; U/S no longitudinal default; IQ is descriptive, NOT probability of same person',
         original_format='V5G/V5H format-compatible pseudonym, not verification of real CNS identity',monitor_url=URL)
    atomic(tmp/'manifest.json',manifest)
    # One explicit list of all verified ledger files (not a wildcard over a mutable directory).
    paths=[a.j/r['path'] for r in files if r['path'].startswith('ledger/')]
    src='read_parquet(['+','.join(q(p) for p in paths)+'],hive_partitioning=false)'
    # IQ is accessible in explicitly named scopes, never as an individual
    # probability. National reference QC measures ORIGINAL APAC anchors only.
    def readlist(prefix,suffix):
        vals=[a.j/r['path'] for r in files if r['path'].startswith(prefix) and r['path'].endswith(suffix)]
        need(vals,'missing quality layer')
        return 'read_parquet(['+','.join(q(p) for p in vals)+'],hive_partitioning=false,union_by_name=true)'
    annual=readlist('quality_v5i1/','/anual.parquet')
    hist=readlist('quality_v5i1/','/historico.parquet')
    iqpaths=[a.j/r['path'] for r in files if r['path'].startswith('quality/')]
    iqsrc='read_parquet(['+','.join(q(p) for p in iqpaths)+'],hive_partitioning=false,union_by_name=true,filename=true)'
    # These views themselves are private; source keys and pseudonyms are not public data.
    (tmp/'views.sql').write_text(f"""-- V5K controlled candidate; not production activation.
CREATE OR REPLACE VIEW v5k_ledger AS SELECT * FROM {src};
CREATE OR REPLACE VIEW v5k_admin AS SELECT uf,competencia,sub,source_file,source_row,row_id,pcdt,procgrp,
  CASE WHEN classe_base IN ('ORIGINAL','C') THEN pid_base END pid_admin,classe_base
  FROM v5k_ledger;
CREATE OR REPLACE VIEW v5k_experimental AS SELECT uf,competencia,sub,source_file,source_row,row_id,pcdt,procgrp,
  pid_experimental,classe_experimental,status_exp,q_vpp_dev05,q_vpp_dev20
  FROM v5k_ledger WHERE classe_experimental IN ('M','G');
CREATE OR REPLACE VIEW v5k_ref_qc_anual AS SELECT * FROM {annual};
CREATE OR REPLACE VIEW v5k_ref_qc_historico AS SELECT * FROM {hist};
CREATE OR REPLACE VIEW v5k_iq_escopos AS SELECT regexp_extract(filename,'quality/(V5[GH])/([^/]+)/',1) versao_iq,
  regexp_extract(filename,'quality/(V5[GH])/([^/]+)/',2) escopo_iq,* EXCLUDE(filename)
  FROM {iqsrc};
-- Reference quality of the ORIGINAL anchor, NOT measured C correctness.
CREATE OR REPLACE VIEW v5k_admin_qc AS
 SELECT a.*, q.ref_qc referencia_qc_anual, q.n referencia_n, q.n_month referencia_n_meses,
   q.flag_ferre_geral referencia_flag_ferre_geral, q.flag_ferre_onco referencia_flag_ferre_onco
 FROM v5k_admin a LEFT JOIN v5k_ref_qc_anual q
 ON a.pid_admin=q.pid AND left(a.competencia,4)=cast(q.ano AS VARCHAR);
""")
    # Private preview, aggregates only. Existing Apache/Access is not touched.
    tr=''.join('<tr>'+''.join('<td>'+html.escape(str(r[k]))+'</td>' for k in ('ano','sub','procgrp','registros','pct_admin','pct_iq95','estratos_prioridade'))+'</tr>' for r in sm if r['ano'] in ('2025','2026'))
    page=f"""<!doctype html><html lang="pt-BR"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Erlen PID | V5K candidata</title>
<style>body{{font:16px system-ui;color:#172c3a;background:#f4f7f8;max-width:1100px;margin:40px auto;padding:0 20px}}h1{{color:#204a59}}table{{border-collapse:collapse;width:100%;background:white}}td,th{{padding:10px;border-bottom:1px solid #dce5e8;text-align:right}}th{{background:#204a59;color:white}}.note{{background:#fff3d6;padding:12px}}</style>
<h1>Erlen PID — V5K candidata</h1><p>Dados V5G {RUNS['V5G']} / V5H {RUNS['V5H']} · IQ V5I.1 {I_RUN} · Processamento {now()}</p>
<p class="note">Auditoria administrativa concluída. Não ativada em produção. Reserva independente preservada. IQ não é probabilidade calibrada; M/G experimentais.</p>
<h2>{TOTAL:,} registros auditados</h2><p>Original + C: {tot['originais']+tot['recuperaveis_c']:,} · divergências: {tot['erros']} · estratos: {len(data):,}</p>
<h2>Cobertura recente</h2><table><thead><tr><th>Ano</th><th>Base</th><th>Grupo</th><th>Registros</th><th>Admin %</th><th>IQ observado %</th><th>Estratos prioritários</th></tr></thead><tbody>{tr}</tbody></table>
<p>Competências disponíveis na edição; classes de qualidade e cobertura não são validação individual.</p></html>"""
    (tmp/'index.html').write_text(page)
    atomic(tmp/'READY_FOR_REVIEW.json',dict(run_id=RUN,manifest_sha=sha(tmp/'manifest.json'),views_sha=sha(tmp/'views.sql'),monitor_sha=sha(tmp/'index.html'),catalog_sha=sha(tmp/'catalogo_pcdt.tsv'),production_ready=False,authorization_required=True))
    if candidate.exists():
        old=rd(candidate/'READY_FOR_REVIEW.json')
        need(all(old[k]==sha(candidate/f) for k,f in [('manifest_sha','manifest.json'),('views_sha','views.sql'),('monitor_sha','index.html'),('catalog_sha','catalogo_pcdt.tsv')]),'existing candidate changed')
        need(rd(candidate/'manifest.json')==manifest,'existing candidate different; no overwrite')
        shutil.rmtree(tmp)
    else:os.replace(tmp,candidate)
    status(a,'V5K_READY_FOR_REVIEW',rows=TOTAL,strata=len(data),triage=dict(counts),totals=tot,manifest_sha=sha(candidate/'manifest.json'),candidate=str(candidate),monitor_preview_only=True)
    return 0
def pack(a):
    names=('audit_status.json','catalog_status.json','finalize_status.json','auditoria_pcdt_ano.tsv','catalogo_preliminar.tsv','candidate/catalogo_pcdt.tsv','candidate/resumo_ano.tsv','candidate/disponibilidade.tsv','candidate/READY_FOR_REVIEW.json','candidate/index.html')
    p=a.archive;t=p.with_name(p.name+'.incoming')
    with tarfile.open(t,'w:gz') as f:
        for n in names:
            x=a.output/n
            if x.is_file():f.add(x,arcname=n)
    os.replace(t,p)
def selftest():
    import duckdb
    with tempfile.TemporaryDirectory() as d:
        p=Path(d);db=duckdb.connect()
        # Raw encodings, conflicting APAC and PA document types, other sex,
        # missing source APAC, eligible C, mismatched identity, no overwrite.
        for sub in ('AM','AQ','AR'):
            n={'AM':"('123456789012345','1','202601','520000','M','0604010000'),('','2','202601','520000','F','0604010000'),('222222222222223','3','202601','520000','M','0604010000')",
               'AQ':"('','1','202601','520000','M','0304010000'),('333333333333334','2','202601','520000','F','0304010000'),('444444444444445','3','202601','520000','F','0304010000')",
               'AR':"('','9','202601','520000','M','0304010000')"}[sub]
            db.execute(f"COPY (SELECT * FROM (VALUES {n}) t(ap_cnspcn,ap_autoriz,ap_cmp,ap_gestao,ap_sexo,ap_pripal)) TO {q(p/(sub+'.parquet'))} (FORMAT PARQUET)")
        db.execute(f"""COPY (SELECT * FROM (VALUES ('1','202601','520000','M','0604010000','P'),('1','202601','520000','F','0604010000','P'),('1','202601','520000','M','0604010000','X'),('3','202601','520000','M','0604010000','P')) t(pa_autoriz,pa_cmp,pa_gestao,pa_sexo,pa_proc_id,pa_docorig)) TO {q(p/'PA.parquet')} (FORMAT PARQUET)""")
        fs={s:[s+'.parquet'] for s in ('AM','AQ','AR','PA')}
        expected(db,p,fs,'GO','202601')
        need(db.execute("SELECT count(*) FROM expected WHERE expected_admin='C'").fetchone()[0]==3,'C fixture')
        table(db,'ledger',"""SELECT 'GO' uf,'202601' competencia,sub,source_file,source_row,row_id,'P' pcdt,procgrp,
               coalesce(expected_admin,'U') classe_base,coalesce(expected_pid,'U_'||row_id) pid_base,
               coalesce(expected_admin,'U') classe_experimental,coalesce(expected_pid,'U_'||row_id) pid_experimental,
               key_eval chave_avaliada,conflict conflito_chave,missing_raw cnspcn_ausente,invalid_raw formato_outro FROM expected""")
        r=rows(db,audit_sql('GO','202601'));need(sum(x['erros'] for x in r)==0,'valid fixture')
        db.execute("UPDATE ledger SET pid_base='R_WRONG' WHERE classe_base='C'")
        need(sum(x['erros'] for x in rows(db,audit_sql('GO','202601')))==3,'bad C detection')
        fs['AR']=[]
        expected(db,p,fs,'GO','202601')
        need(db.execute("SELECT count(*) FROM expected WHERE expected_admin='C'").fetchone()[0]==0,'missing APAC rejection')
    print('SELFTEST_OK V5K: deterministic C, conflicting reference, PA sex/doc, missing APAC, physical audit',flush=True)
def main():
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('audit','catalog','finalize','pack','self-test'))
    p.add_argument('--output',type=Path,default=OUT);p.add_argument('--j',type=Path,default=J);p.add_argument('--spill',type=Path,default=Path('/var/tmp/erlen_v5k_spill_ferre'))
    p.add_argument('--deadline',type=int,default=int(time.time()+12*3600));p.add_argument('--workers',type=int,default=2);p.add_argument('--threads',type=int,default=3);p.add_argument('--memory',default='8GB');p.add_argument('--archive',type=Path)
    a=p.parse_args()
    if a.mode=='self-test':selftest();return
    a.output=private(a.output)
    if a.mode=='pack':need(a.archive is not None,'archive path');pack(a);return
    try:
        rc=globals()[a.mode](a) or 0
        raise SystemExit(rc)
    except Exception as e:
        status(a,a.mode.upper()+'_FAILED',error=type(e).__name__,detail=str(e)[:300]);raise
if __name__=='__main__':main()
