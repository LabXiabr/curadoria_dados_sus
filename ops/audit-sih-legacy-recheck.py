#!/usr/bin/env python3
"""SUSLabX: reauditoria SIH 200801_ sem alterar PostgreSQL ou Parquet.
Reutiliza a auditoria original e preserva os relatorios e resultados anteriores.
"""
from __future__ import annotations
import argparse
import datetime as dt
import importlib.util
import json
import os
import shutil
import subprocess
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from psycopg import sql

A = None
LINEAGE = ('service','dbc','schema','table','subsystem','uf','competencia')
PREFIXES = ('_suslake_source_', '_suslabx_source_')
EXTRA = ['original_verify_status','original_verify_error','lineage_prefix',
         'lineage_rows_checked','recheck_status','recheck_error']

def load_audit():
    path = Path(__file__).resolve().with_name('audit-psql-parquet.py')
    spec = importlib.util.spec_from_file_location('audit_base', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.BASE = mod.load_base()
    return mod


def lineage_plan(pg_schema, pq_schema):
    """Exige igualdade de nomes, ordem e tipos das colunas PG.
    Somente os sete campos de origem conhecidos podem ser adicionais.
    """
    if len(set(pq_schema.names)) != len(pq_schema.names):
        raise ValueError('COLUNAS_PARQUET_DUPLICADAS')
    if A.BASE.compatible(pg_schema, pq_schema):
        return '', []
    for prefix in PREFIXES:
        names = [prefix + k for k in LINEAGE]
        if set(names) & set(pg_schema.names):
            continue
        if not all(k in pq_schema.names for k in names):
            continue
        projected = pa.schema([f for f in pq_schema if f.name not in names])
        if not A.BASE.compatible(pg_schema, projected):
            continue
        if not all(pa.types.is_string(pq_schema.field(k).type) or
                   pa.types.is_large_string(pq_schema.field(k).type) for k in names):
            raise ValueError('TIPOS_PROVENIENCIA_INVALIDOS')
        return prefix, names
    raise ValueError('SCHEMA_DIVERGENTE_ALEM_DA_PROVENIENCIA')


def check_lineage_batch(batch, names, r):
    for col, key in zip(names, LINEAGE):
        arr = batch.column(batch.schema.get_field_index(col))
        if arr.null_count or (len(arr) and not pc.all(pc.equal(arr, r[key])).as_py()):
            raise ValueError('PROVENIENCIA_DIVERGENTE:' + col)


def recheck(r):
    x = dict(r)
    x.update(original_verify_status=r['verify_status'],original_verify_error=r['verify_error'],
             recheck_status='ERRO',recheck_error='',lineage_prefix='',lineage_rows_checked='')
    try:
        p = Path(r['path']); st = p.stat()
        if st.st_size != int(r['pq_bytes']):
            raise ValueError('TAMANHO_ALTERADO_DESDE_MEDICAO')
        pf = pq.ParquetFile(p,page_checksum_verification=True)
        t = time.monotonic()
        con = A.live_connection(r['service'])
        with con.transaction(), con.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            cur.execute('SELECT to_regclass(%s)::oid',
                        (A.BASE.qid(r['schema'])+'.'+A.BASE.qid(r['table']),))
            if cur.fetchone()[0] != int(r['oid']):
                raise ValueError('OID_ORIGEM_ALTERADO')
            schema = A.BASE.get_schema(cur,r)
            prefix, names = lineage_plan(schema,pf.schema_arrow)
            x['lineage_prefix'] = prefix or 'SEM_COLUNAS_ADICIONAIS'
            cur.execute(sql.SQL('SELECT count(*) FROM {}').format(sql.Identifier(r['schema'],r['table'])))
            pg_count = cur.fetchone()[0]
        x.update(rows_live_pg=pg_count,pg_count_seconds=round(time.monotonic()-t,6))
        # Reuse the previous full decode only when the byte hash and decoded count agree.
        # For other errors, repeat the complete physical verification.
        t = time.monotonic(); sha = A.digest(p)
        x.update(sha256=sha,sha256_seconds=round(time.monotonic()-t,6))
        if r['sha256'] and sha != r['sha256']:
            raise ValueError('HASH_ALTERADO_DESDE_AUDITORIA_ORIGINAL')
        old_decode = (r['verify_error'] == 'SCHEMA_DIVERGENTE' and
                      bool(r['sha256']) and sha == r['sha256'] and
                      r['rows_decoded_pq'].isdigit() and
                      int(r['rows_decoded_pq']) == pf.metadata.num_rows)
        t = time.monotonic(); n = 0
        if old_decode:
            n = int(r['rows_decoded_pq'])
            if names:
                checked = 0
                for batch in pf.iter_batches(batch_size=65536,columns=names,use_threads=False):
                    batch.validate(full=True); check_lineage_batch(batch,names,r)
                    checked += batch.num_rows
                if checked != n: raise ValueError('CONTAGEM_PROVENIENCIA_DIVERGENTE')
        else:
            for batch in pf.iter_batches(batch_size=65536,use_threads=False):
                batch.validate(full=True); check_lineage_batch(batch,names,r)
                n += batch.num_rows
        x.update(rows_decoded_pq=n,lineage_rows_checked=n if names else 0,
                 pq_decode_seconds=round(time.monotonic()-t,6),schema_compatible=1)
        end=p.stat()
        if (st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)!=(end.st_dev,end.st_ino,end.st_size,end.st_mtime_ns):
            raise ValueError('PARQUET_ALTERADO_DURANTE_REAUDITORIA')
        if not (n == pg_count == int(r['recorded_pg']) == int(r['recorded_pq']) == pf.metadata.num_rows):
            raise ValueError('CONTAGENS_DIVERGENTES')
        x.update(verify_status='ESTRUTURAL_OK' if n else 'VAZIO_REVISAR',verify_error='',recheck_status='OK')
    except Exception as e:
        x.update(verify_status='ERRO',verify_error=' '.join(str(e).split()),recheck_error=' '.join(str(e).split()))
    return x


def benchmark(r, old, work, memory, min_free):
    x = {k:r.get(k,'') for k in A.COMMON}
    x.update(sample=old['sample'],pq_bytes=r['pq_bytes'],rows=r['pq_footer_rows'],status='ERROR',error='')
    try:
        if r['verify_status'] != 'ESTRUTURAL_OK':
            raise ValueError('REVERIFICACAO_ESTRUTURAL_NAO_OK')
        if shutil.disk_usage(work).free < min_free:
            raise ValueError('RESERVA_DISCO')
        p = Path(r['path']); st=p.stat()
        if A.digest(p)!=r['sha256']: raise ValueError('HASH_ALTERADO')
        n=int(r['pq_footer_rows'])
        with tempfile.TemporaryDirectory(prefix='bench_',dir=work) as td:
            td=Path(td); t=time.monotonic()
            con=duckdb.connect(str(td/'restore.duckdb'),config={'threads':'1','memory_limit':memory,
                              'temp_directory':str(td/'spill'),'max_temp_directory_size':'50GiB'})
            try:
                con.execute('CREATE TABLE restored AS SELECT * FROM read_parquet(?,hive_partitioning=false)',[str(p)])
                con.execute('CHECKPOINT'); x.update(restore_seconds=round(time.monotonic()-t,6),duckdb_bytes=(td/'restore.duckdb').stat().st_size)
                if con.execute('SELECT count(*) FROM restored').fetchone()[0]!=n: raise ValueError('RESTORE_COUNT')
                def diff(a,b,params):
                    return con.execute(f'SELECT EXISTS(SELECT * FROM ({a} EXCEPT ALL {b}) AS d LIMIT 1)',params).fetchone()[0]
                t=time.monotonic(); a='SELECT * FROM restored'; b='SELECT * FROM read_parquet(?,hive_partitioning=false)'
                if diff(a,b,[str(p)]) or diff(b,a,[str(p)]): raise ValueError('RESTORE_CONTENT')
                x['restore_compare_seconds']=round(time.monotonic()-t,6)
                t=time.monotonic(); q=A.BASE.export_one(r,td/'fresh_pg',td)
                x['pg_reexport_seconds']=round(time.monotonic()-t,6)
                if q['status']!='OK': raise ValueError('PG_REEXPORT: '+q['error'])
                fresh=Path(q['path']); native=pq.ParquetFile(fresh).schema_arrow
                lineage_plan(native,pq.ParquetFile(p).schema_arrow)
                if q['rows_pg']!=n: raise ValueError('PG_REEXPORT_COUNT')
                if len({c.casefold() for c in native.names})!=len(native.names): raise ValueError('COLUNAS_AMBIGUAS_DUCKDB')
                cols=', '.join(A.BASE.qid(c) for c in native.names)
                a=f'SELECT {cols} FROM restored'; b=f'SELECT {cols} FROM read_parquet(?,hive_partitioning=false)'
                t=time.monotonic()
                if diff(a,b,[str(fresh)]) or diff(b,a,[str(fresh)]): raise ValueError('PG_CONTENT_DIVERGENT')
                x['pg_compare_seconds']=round(time.monotonic()-t,6)
                end=p.stat()
                if (st.st_ino,st.st_size,st.st_mtime_ns)!=(end.st_ino,end.st_size,end.st_mtime_ns): raise ValueError('PARQUET_ALTERADO_DURANTE_BENCHMARK')
                x['status']='RESTORE_PG_CONTEUDO_OK'
            finally: con.close()
    except Exception as e: x.update(status='ERROR',error=' '.join(str(e).split()))
    return x


def main():
    global A
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run',required=True)
    ap.add_argument('--repo',required=True)
    ap.add_argument('--jobs',type=int,default=4)
    ap.add_argument('--limit',type=int,default=0,help='Piloto; nao publica consolidado integral')
    ap.add_argument('--duckdb-memory',default='4GiB')
    ap.add_argument('--min-free-gib',type=int,default=500)
    args=ap.parse_args()
    if args.jobs<1 or args.limit<0 or args.min_free_gib<1: ap.error('Parametros invalidos')
    A=load_audit(); run=Path(args.run).resolve(); repo=Path(args.repo).resolve()
    source=run/'verification.tsv'; restores=run/'restore.tsv'; summary=json.loads((run/'summary.json').read_text())
    rows=A.read_tsv(source); samples=A.read_tsv(restores)
    if len(rows)!=summary['verified'] or dict(Counter(r['verify_status'] for r in rows))!=summary['verification']:
        raise RuntimeError('AUDITORIA_ORIGINAL_INCOMPLETA_OU_INCONSISTENTE')
    key=lambda r:A.tuplekey(r,A.KEY)
    if len({key(r) for r in rows})!=len(rows): raise RuntimeError('ORIGENS_DUPLICADAS')
    targets=[r for r in rows if r['system']=='SIH' and r['series']=='200801_' and r['verify_status']=='ERRO']
    errors=Counter(r['verify_error'] for r in targets)
    print('SIH_ERROS',len(targets),'TIPOS',dict(errors),flush=True)
    if not targets: raise RuntimeError('SEM_ALVOS')
    if args.limit:
        # Representatives across subsystem/service first, then fill remaining slots.
        first={}
        for r in targets: first.setdefault((r['subsystem'],r['service']),r)
        selected=list(first.values())[:args.limit]; seen={key(r) for r in selected}
        selected+=( [r for r in targets if key(r) not in seen][:max(0,args.limit-len(selected))] )
    else: selected=targets
    rid='recheck_sih_'+dt.datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    out=run/rid; out.mkdir(); work=out/'work'; work.mkdir()
    print('RECHECK_START',out,'alvos',len(selected),flush=True)
    result={}; counts=Counter(); start=time.monotonic()
    import csv
    with (out/'recheck.tsv').open('x',encoding='utf-8',newline='') as f, ThreadPoolExecutor(max_workers=args.jobs) as ex:
        w=csv.DictWriter(f,fieldnames=A.COMMON+A.SIZES+A.VERIFY+EXTRA,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader()
        for i in range(0,len(selected),128):
            for x in ex.map(recheck,selected[i:i+128]):
                result[key(x)]=x; counts[x['recheck_status']]+=1; w.writerow(x)
                if args.limit: print(x['dbc'],x['recheck_status'],x['lineage_prefix'],x['recheck_error'],flush=True)
            f.flush(); os.fsync(f.fileno()); print('RECHECK',len(result),len(selected),dict(counts),'seconds',round(time.monotonic()-start,1),flush=True)
    if args.limit:
        print('PILOTO_DONE',dict(counts),out,flush=True); return 0 if not counts['ERRO'] else 10
    combined=[result.get(key(r),r) for r in rows]
    sample_fields=A.COMMON+['sample','pq_bytes','rows','status','error','restore_seconds','duckdb_bytes','restore_compare_seconds','pg_reexport_seconds','pg_compare_seconds']
    new_samples=[]
    with (out/'restore_recheck.tsv').open('x',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=sample_fields,delimiter='\t',lineterminator='\n',extrasaction='ignore'); w.writeheader()
        for old in samples:
            if old['status']=='ERROR' and key(old) in result:
                x=benchmark(result[key(old)],old,work,args.duckdb_memory,args.min_free_gib*1024**3)
                w.writerow(x); f.flush(); os.fsync(f.fileno()); print('RESTORE_RECHECK',x['dbc'],x['status'],x['error'],flush=True)
                new_samples.append(x)
            else: new_samples.append(old)
    A.write_tsv(out/'verification_revised.tsv',A.COMMON+A.SIZES+A.VERIFY,combined)
    good=[r for r in combined if r['verify_status']=='ESTRUTURAL_OK']
    A.write_tsv(out/'candidatos_revisao.tsv',A.COMMON+A.SIZES+A.VERIFY,good)
    report=repo/'research'/'psql_parquet'/run.name/rid; report.mkdir(parents=True)
    A.emit_aggregates(report,good,'volume_estrutural_ok')
    a=Counter(A.tuplekey(r,A.GROUP)+(r['verify_status'],) for r in combined)
    A.write_tsv(report/'verificacao_resumo.tsv',list(A.GROUP)+['status','n'],[dict(zip(list(A.GROUP)+['status','n'],[*k,v])) for k,v in sorted(a.items())])
    pubfields=['system','series','subsystem','service','sample','pq_bytes','rows','status','restore_seconds','duckdb_bytes','restore_compare_seconds','pg_reexport_seconds','pg_compare_seconds']
    A.write_tsv(report/'benchmark_recuperacao.tsv',pubfields,new_samples)
    revised=dict(summary,verification=dict(Counter(r['verify_status'] for r in combined)),sample_status=dict(Counter(r['status'] for r in new_samples)),recheck_sih=dict(counts),original_audit=run.name,original_verification_sha256=A.digest(source),original_restore_sha256=A.digest(restores),script_sha256=A.digest(Path(__file__)),method='Strict source schema; validate all seven lineage fields if present; prior full decode reused only on matching SHA256 and decoded row count; current PG count; exact bidirectional EXCEPT ALL for rechecked recovery samples. Original storage measurement preserved.',automatic_drop=False,external_qc_required=True,full_content_equivalence_not_proven=True)
    A.write_json(out/'summary.json',revised); A.write_json(report/'resultado.json',revised)
    (run/'LATEST_RECHECK_SIH').write_text(str(out)+'\n')
    print('RECHECK_DONE',json.dumps(revised), 'REPORT',report,flush=True)
    return 0 if not counts['ERRO'] and not revised['sample_status'].get('ERROR',0) else 10

if __name__=='__main__': raise SystemExit(main())
