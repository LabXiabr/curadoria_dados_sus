#!/usr/bin/env python3
"""SUSLabX: auditoria pareada, leitura integral e benchmark de recuperacao.
Nunca escreve no PostgreSQL, nunca remove arquivos do lake.
"""
from __future__ import annotations
import argparse, csv, datetime as dt, hashlib, importlib.util, json, os, platform
import shutil, subprocess, sys, time, threading, tempfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import duckdb, psycopg, pyarrow as pa, pyarrow.parquet as pq
from psycopg import sql

SERVICES=('bureta','pipeta')
KEY=('service','schema','table')
GROUP=('system','series','subsystem','service')
COMMON=['system','series','subsystem','service','uf','competencia','dbc','schema','table','path','source_status','recorded_pg','recorded_pq']
SIZES=['status','reason','pg_data_bytes','pg_index_bytes','pg_total_bytes','pq_bytes','pq_allocated_bytes','pq_footer_rows','oid']
VERIFY=['verify_status','verify_error','rows_live_pg','rows_decoded_pq','sha256','pg_count_seconds','pq_decode_seconds','sha256_seconds','schema_compatible']
TLS=threading.local()
BASE=None

def utc(): return dt.datetime.now(dt.timezone.utc).isoformat()
def read_tsv(p):
    with p.open(encoding='utf-8',newline='') as f: return list(csv.DictReader(f,delimiter='\t'))
def digest(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()
def write_tsv(p,fields,rows):
    with p.open('x',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader(); w.writerows(rows)
def write_json(p,obj):
    p.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
def relocate(s,lake):
    if s=='/dados/abertos/suslake' or s.startswith('/dados/abertos/suslake/'):
        s=str(lake)+s[len('/dados/abertos/suslake'):]
    return Path(s).resolve()
def tuplekey(r,fields): return tuple(r[k] for k in fields)
def load_base():
    p=Path(__file__).resolve().with_name('sia-psql-snapshot-overnight_arrow.py')
    spec=importlib.util.spec_from_file_location('sia_arrow_base',p)
    m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m

def sources(lake,args):
    state=lake/'state'/'overnight'
    specs=[('RESTANTES','LATEST_RESTANTES','parquet_results.tsv',args.restantes),('SIA','LATEST_SIA','sia_parquet_results.tsv',args.sia),('SIH','LATEST','sih_parquet_results.tsv',args.sih)]
    rows=[]; provenance=[]
    for label,pointer,filename,explicit in specs:
        run=relocate(explicit or (state/pointer).read_text().strip(),lake)
        f=run/filename
        raw=read_tsv(f)
        if not raw: raise RuntimeError(f'Manifesto vazio: {f}')
        provenance.append(dict(scope=label,run=run.name,manifest=filename,sha256=digest(f),rows=len(raw)))
        for x in raw:
            r={k:x.get(k,'') or '' for k in COMMON}
            r.update(system=x.get('system') or label,series=x.get('series') or '200801_',source_status=x.get('status',''),recorded_pg=x.get('rows_pg') or x.get('source_rows') or '',recorded_pq=x.get('rows_parquet') or x.get('parquet_rows') or '')
            if r['path']: r['path']=str(relocate(r['path'],lake))
            rows.append(r)
    # Physical SQL and parquet must form an unambiguous one-to-one match.
    pg=Counter(tuplekey(r,KEY) for r in rows if r['source_status'] in ('OK','SKIP_OK'))
    paths=Counter(r['path'] for r in rows if r['source_status'] in ('OK','SKIP_OK'))
    for r in rows:
        r['status']='CANDIDATO'; r['reason']=''
        if r['source_status'] not in ('OK','SKIP_OK'): r.update(status='EXCLUIDO',reason='EXPORTACAO_SEM_SUCESSO')
        elif r['service'] not in SERVICES or not all(r[k] for k in KEY): r.update(status='EXCLUIDO',reason='ORIGEM_INVALIDA')
        elif pg[tuplekey(r,KEY)]!=1 or paths[r['path']]!=1: r.update(status='EXCLUIDO',reason='ORIGEM_OU_CAMINHO_DUPLICADO')
        elif not r['recorded_pg'].isdigit() or r['recorded_pg']!=r['recorded_pq']: r.update(status='EXCLUIDO',reason='CONTAGEM_MANIFESTO_INVALIDA')
        elif not r['path'] or not Path(r['path']).is_relative_to(lake): r.update(status='EXCLUIDO',reason='CAMINHO_FORA_DO_LAKE')
    return rows,provenance

def connect(svc):
    return psycopg.connect(f'service={svc}',autocommit=True,connect_timeout=15, options='-c default_transaction_read_only=on -c max_parallel_workers_per_gather=0 -c statement_timeout=1800000',application_name='suslabx_audit_readonly')

def size_catalog(rows):
    meta={}; found={}
    for svc in SERVICES:
        targets=[r for r in rows if r['service']==svc and r['status']=='CANDIDATO']
        with connect(svc) as con, con.cursor() as cur:
            cur.execute('SELECT current_setting(\'server_version\'), pg_database_size(current_database())')
            ver,dbsize=cur.fetchone(); meta[svc]={'server_version':ver,'database_bytes':dbsize,'measured_utc':utc()}
            for i in range(0,len(targets),500):
                chunk=targets[i:i+500]
                cur.execute('''SELECT n.nspname,c.relname,c.oid,c.relkind,c.relhassubclass,
                    pg_table_size(c.oid),pg_indexes_size(c.oid),pg_total_relation_size(c.oid)
                    FROM unnest(%s::text[],%s::text[]) AS t(s,t)
                    JOIN pg_namespace n ON n.nspname=t.s
                    JOIN pg_class c ON c.relnamespace=n.oid AND c.relname=t.t
                    WHERE c.relkind IN ('r','p')''',([r['schema'] for r in chunk],[r['table'] for r in chunk]))
                for sc,tb,oid,kind,children,data,idx,total in cur:
                    found[(svc,sc,tb)]=(oid,kind,children,data,idx,total)
                if (i//500)%20==0: print('MEDICAO_PG',svc,min(i+500,len(targets)),len(targets),flush=True)
    return found,meta

def measure(r,catalog):
    x=dict(r)
    if x['status']!='CANDIDATO': return x
    try:
        oid,kind,children,data,idx,total=catalog[tuplekey(x,KEY)]
        if kind!='r' or children: raise ValueError('RELACAO_PARTICIONADA_OU_HERDADA')
        if total!=data+idx: raise ValueError('TAMANHOS_PG_INCONSISTENTES')
        p=Path(x['path']); st=p.stat()
        pf=pq.ParquetFile(p); n=pf.metadata.num_rows
        if n!=int(x['recorded_pq']): raise ValueError('CONTAGEM_FOOTER_DIVERGENTE')
        x.update(status='PAREADO',pg_data_bytes=data,pg_index_bytes=idx,pg_total_bytes=total,pq_bytes=st.st_size,pq_allocated_bytes=st.st_blocks*512,pq_footer_rows=n,oid=oid,reason='',_inode=(st.st_dev,st.st_ino))
    except Exception as e: x.update(status='EXCLUIDO',reason=' '.join(str(e).split()))
    return x

def aggregate(rows,fields):
    d=defaultdict(Counter)
    for r in rows:
        a=d[tuplekey(r,fields)]; a['manifest_entries']+=1
        if r['status']!='PAREADO': a['excluded_entries']+=1; continue
        a['paired_files']+=1
        for k in ('pg_data_bytes','pg_index_bytes','pg_total_bytes','pq_bytes','pq_allocated_bytes','pq_footer_rows'): a[k]+=int(r[k])
        if int(r['pq_footer_rows'])==0: a['zero_rows']+=1
    for key,a in sorted(d.items()):
        z=dict(zip(fields,key)); z.update({k:a[k] for k in ('manifest_entries','excluded_entries','paired_files','zero_rows','pg_data_bytes','pg_index_bytes','pg_total_bytes','pq_bytes','pq_allocated_bytes','pq_footer_rows')})
        p=a['pq_bytes']; t=a['pg_total_bytes']; b=a['pg_data_bytes']; n=a['pq_footer_rows']
        z.update(reduction_total_pct=round(100*(1-p/t),6) if t else '',reduction_data_pct=round(100*(1-p/b),6) if b else '',factor_total=round(t/p,6) if p else '',factor_data=round(b/p,6) if p else '',pg_total_bytes_per_row=round(t/n,6) if n else '',pq_bytes_per_row=round(p/n,6) if n else '')
        yield z

def emit_aggregates(report,rows,prefix):
    for name,fields in [('total',()),('sistema',('system',)),('subsistema',('system','series','subsystem')),('servidor',GROUP)]:
        a=list(aggregate(rows,fields));
        if a: write_tsv(report/f'{prefix}_{name}.tsv',list(a[0]),a)

def live_connection(svc):
    cache=getattr(TLS,'connections',None)
    if cache is None: cache=TLS.connections={}
    if svc not in cache or cache[svc].closed or cache[svc].broken: cache[svc]=connect(svc)
    return cache[svc]

def verify(r):
    x=dict(r); x.update(verify_status='PENDENTE',verify_error='')
    try:
        p=Path(x['path']); start=p.stat(); t=time.monotonic()
        pf=pq.ParquetFile(p,page_checksum_verification=True)
        n=0
        for batch in pf.iter_batches(batch_size=65536,use_threads=False):
            batch.validate(full=True); n+=batch.num_rows
        x.update(rows_decoded_pq=n,pq_decode_seconds=round(time.monotonic()-t,6))
        t=time.monotonic(); x['sha256']=digest(p); x['sha256_seconds']=round(time.monotonic()-t,6)
        end=p.stat()
        if (start.st_size,start.st_mtime_ns,start.st_ino)!=(end.st_size,end.st_mtime_ns,end.st_ino) or start.st_size!=int(r['pq_bytes']): raise ValueError('PARQUET_ALTERADO_DURANTE_AUDITORIA')
        t=time.monotonic(); con=live_connection(r['service'])
        with con.transaction(),con.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            cur.execute('SELECT to_regclass(%s)::oid',(BASE.qid(r['schema'])+'.'+BASE.qid(r['table']),))
            if cur.fetchone()[0]!=int(r['oid']): raise ValueError('OID_ORIGEM_ALTERADO')
            schema=BASE.get_schema(cur,r)
            x['schema_compatible']=int(BASE.compatible(schema,pf.schema_arrow))
            cur.execute(sql.SQL('SELECT count(*) FROM {}').format(sql.Identifier(r['schema'],r['table'])))
            x['rows_live_pg']=cur.fetchone()[0]
        x['pg_count_seconds']=round(time.monotonic()-t,6)
        if n!=x['rows_live_pg'] or n!=int(r['recorded_pg']): raise ValueError('CONTAGENS_DIVERGENTES')
        if not x['schema_compatible']: raise ValueError('SCHEMA_DIVERGENTE')
        x['verify_status']='ESTRUTURAL_OK' if n else 'VAZIO_REVISAR'
    except Exception as e: x.update(verify_status='ERRO',verify_error=' '.join(str(e).split()))
    return x

def sample_plan(rows):
    groups=defaultdict(list)
    for r in rows:
        if r['status']=='PAREADO' and int(r['pq_footer_rows'])>0: groups[tuplekey(r,GROUP)].append(r)
    for key,rs in sorted(groups.items()):
        rs.sort(key=lambda x:(int(x['pq_bytes']),x['dbc']))
        seen=set()
        for label,i in [('small',0),('median',len(rs)//2),('largest',len(rs)-1)]:
            r=rs[i]
            if r['path'] not in seen: seen.add(r['path']); yield label,r

def benchmark(label,r,work,min_free,memory,compare):
    x={k:r[k] for k in COMMON}; x.update(sample=label,pq_bytes=r['pq_bytes'],rows=r['pq_footer_rows'],status='ERROR',error='')
    try:
        if shutil.disk_usage(work).free<min_free: raise ValueError('RESERVA_DISCO')
        with tempfile.TemporaryDirectory(prefix='bench_',dir=work) as td:
            td=Path(td); p=Path(r['path']); db=td/'restore.duckdb'; t=time.monotonic()
            con=duckdb.connect(str(db),config={'threads':'1','memory_limit':memory,'temp_directory':str(td/'spill'),'max_temp_directory_size':'50GiB'})
            try:
                con.execute('CREATE TABLE restored AS SELECT * FROM read_parquet(?,hive_partitioning=false)',[str(p)])
                con.execute('CHECKPOINT'); x['restore_seconds']=round(time.monotonic()-t,6); x['duckdb_bytes']=db.stat().st_size
                n=con.execute('SELECT count(*) FROM restored').fetchone()[0]
                if n!=int(r['pq_footer_rows']): raise ValueError('RESTORE_COUNT')
                t=time.monotonic()
                # Exact multiset comparison, preserving repeated rows and NULLs.
                def diff(a,b,params):
                    return con.execute(f'SELECT EXISTS(SELECT * FROM ({a} EXCEPT ALL {b}) AS d LIMIT 1)',params).fetchone()[0]
                a='SELECT * FROM restored'; b='SELECT * FROM read_parquet(?,hive_partitioning=false)'
                if diff(a,b,[str(p)]) or diff(b,a,[str(p)]): raise ValueError('RESTORE_CONTENT')
                x['restore_compare_seconds']=round(time.monotonic()-t,6); x['status']='RESTORE_OK'
                if compare:
                    t=time.monotonic(); q=BASE.export_one(r,td/'fresh_pg',td)
                    x['pg_reexport_seconds']=round(time.monotonic()-t,6)
                    if q['status']!='OK': raise ValueError('PG_REEXPORT: '+q['error'])
                    fresh=Path(q['path']); aa='SELECT * FROM read_parquet(?,hive_partitioning=false)'
                    if q['rows_pg']!=n or not BASE.compatible(pq.ParquetFile(fresh).schema_arrow,pq.ParquetFile(p).schema_arrow): raise ValueError('PG_REEXPORT_SCHEMA_OR_COUNT')
                    t=time.monotonic()
                    if diff(a,aa,[str(fresh)]) or diff(aa,a,[str(fresh)]): raise ValueError('PG_CONTENT_DIVERGENT')
                    x['pg_compare_seconds']=round(time.monotonic()-t,6); x['status']='RESTORE_PG_CONTEUDO_OK'
            finally: con.close()
    except Exception as e: x.update(status='ERROR',error=' '.join(str(e).split()))
    return x

def git_save(repo,report,message):
    rel=report.relative_to(repo); script=Path(__file__).resolve().relative_to(repo)
    paths=[str(script),str(rel)]
    subprocess.run(['git','-C',str(repo),'add','--',*paths],check=True)
    subprocess.run(['git','-C',str(repo),'-c','user.name=ferrebioinfo','-c','user.email=24607303+ferrebioinfo@users.noreply.github.com','commit','--only','-m',message,'--',*paths],check=True)

def main():
    global BASE
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',default='/dados/abertos/suslabx'); ap.add_argument('--jobs',type=int,default=4); ap.add_argument('--min-free-gib',type=int,default=500); ap.add_argument('--duckdb-memory',default='4GiB')
    for s in ('restantes','sia','sih'): ap.add_argument('--'+s)
    ap.add_argument('--repo',required=True); ap.add_argument('--git-commit',action='store_true'); ap.add_argument('--sample-compare-pg',action='store_true'); ap.add_argument('--measure-only',action='store_true')
    args=ap.parse_args(); assert args.jobs>=1 and args.min_free_gib>=1
    BASE=load_base(); lake=Path(args.lake_root).resolve(); repo=Path(args.repo).resolve()
    rid='audit_'+dt.datetime.now().strftime('%Y%m%d_%H%M%S_%f'); run=lake/'state'/'psql_retirement'/rid; run.mkdir(parents=True)
    report=repo/'research'/'psql_parquet'/rid; report.mkdir(parents=True)
    (run.parent/'LATEST').write_text(str(run)+'\n'); print('AUDIT_RUN',run,'REPORT',report,flush=True)
    rows,prov=sources(lake,args); catalog,meta=size_catalog(rows)
    with ThreadPoolExecutor(max_workers=args.jobs) as ex:
        measured=[]
        for i,x in enumerate(ex.map(lambda r:measure(r,catalog),rows),1):
            measured.append(x)
            if i%5000==0: print('MEDICAO_PARQUET',i,len(rows),flush=True)
    inodes=Counter(r['_inode'] for r in measured if r['status']=='PAREADO')
    for r in measured:
        if r['status']=='PAREADO' and inodes[r['_inode']]>1: r.update(status='EXCLUIDO',reason='INODE_COMPARTILHADO_ENTRE_ORIGENS')
    write_tsv(run/'sizes.tsv',COMMON+SIZES,measured); emit_aggregates(report,measured,'volume')
    write_json(report/'metodologia.json',dict(timestamp_utc=utc(),sources=prov,postgresql=meta,python=platform.python_version(),pyarrow=pa.__version__,duckdb=duckdb.__version__,psycopg=psycopg.__version__,machine=platform.machine(),cpu_count=os.cpu_count(),jobs=args.jobs,measurement='pg_table_size includes heap, TOAST and auxiliary forks; pg_indexes_size separately; pg_total_relation_size = sum. Parquet file apparent bytes and allocated st_blocks*512. Only paired, unambiguous manifest entries with matching footer counts. Sizes measured live, not original migration date. DB total is context only; no WAL or shared catalog assigned to tables.',limitations='Manifest scope only; excluded missing SQL not represented by successful export manifests. No external CQ or full live PG content equality implied. No deletion authorization.',sample='Deterministic smallest, median and largest nonempty file per system/series/subsystem/service; no cold-cache guarantee.',git_source=subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip(),script_sha256=digest(Path(__file__))))
    if args.git_commit: git_save(repo,report,'research: measure paired PostgreSQL and Parquet storage')
    print('MEDICAO_DONE',report,flush=True)
    if args.measure_only: return 0
    pairs=[r for r in measured if r['status']=='PAREADO']; work=run/'work'; work.mkdir()
    # Execute stratified restore before the full scan so measurements survive interruption.
    sample_fields=COMMON+['sample','pq_bytes','rows','status','error','restore_seconds','duckdb_bytes','restore_compare_seconds','pg_reexport_seconds','pg_compare_seconds']
    samples=[]
    with (run/'restore.tsv').open('x',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=sample_fields,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader()
        for label,r in sample_plan(pairs):
            x=benchmark(label,r,work,args.min_free_gib*1024**3,args.duckdb_memory,args.sample_compare_pg); samples.append(x); w.writerow(x); f.flush(); os.fsync(f.fileno()); print('RESTORE',r['system'],r['series'],r['subsystem'],r['service'],label,x['status'],flush=True)
    # Public benchmark report has no local paths or schema/table identifiers.
    pubfields=['system','series','subsystem','service','sample','pq_bytes','rows','status','restore_seconds','duckdb_bytes','restore_compare_seconds','pg_reexport_seconds','pg_compare_seconds']
    write_tsv(report/'benchmark_recuperacao.tsv',pubfields,samples)
    if args.git_commit: git_save(repo,report,'research: benchmark DuckDB recovery from Parquet')
    verified=[]; counts=Counter(); start=time.monotonic()
    with (run/'verification.tsv').open('x',encoding='utf-8',newline='') as f, ThreadPoolExecutor(max_workers=args.jobs) as ex:
        w=csv.DictWriter(f,fieldnames=COMMON+SIZES+VERIFY,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader()
        # Bounded in-flight work, avoid submitting 193k futures at once.
        for j in range(0,len(pairs),256):
            for x in ex.map(verify,pairs[j:j+256]):
                verified.append(x); counts[x['verify_status']]+=1; w.writerow(x)
            f.flush(); os.fsync(f.fileno()); print('VERIFICACAO',len(verified),len(pairs),dict(counts),'seconds',round(time.monotonic()-start,1),flush=True)
    good=[r for r in verified if r['verify_status']=='ESTRUTURAL_OK']; emit_aggregates(report,good,'volume_estrutural_ok')
    a=Counter(tuplekey(r,GROUP)+(r['verify_status'],) for r in verified)
    write_tsv(report/'verificacao_resumo.tsv',list(GROUP)+['status','n'],[dict(zip(list(GROUP)+['status','n'],[*k,v])) for k,v in sorted(a.items())])
    write_tsv(run/'candidatos_revisao.tsv',COMMON+SIZES+VERIFY,good)
    summary=dict(manifest_entries=len(rows),paired=len(pairs),excluded=len(rows)-len(pairs),verified=len(verified),verification=dict(counts),sample_status=dict(Counter(r['status'] for r in samples)),automatic_drop=False,external_qc_required=True,full_content_equivalence_not_proven=True)
    write_json(report/'resultado.json',summary); write_json(run/'summary.json',summary)
    if args.git_commit: git_save(repo,report,'research: record structural verification and recovery audit')
    print('AUDIT_DONE',json.dumps(summary),flush=True); return 0
if __name__=='__main__': raise SystemExit(main())
