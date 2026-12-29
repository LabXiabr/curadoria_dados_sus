#!/usr/bin/env python3
"""Aggregate completeness of native APAC attributes (GO/SP, 2025-26).
Uses V2's manifest paths and never outputs raw identifiers or quasi-identifiers.
"""
import argparse, csv, hashlib, json, os, re, sys
from collections import defaultdict
from pathlib import Path
import duckdb

def qi(x): return '"' + x.replace('"','""') + '"'
def ql(x): return "'" + str(x).replace("'","''") + "'"
def category(n):
    n=n.lower()
    if re.search(r'(^|_)(cnspcn|cns|cns_pcn)(_|$)',n):return 'CNSPCN'
    if re.search(r'(^|_)(cep[a-z0-9_]*|codcep)(_|$)',n):return 'CEP'
    if re.search(r'(^|_)(dt_?nasc[a-z0-9_]*|nasc[a-z0-9_]*|dob|data_nascimento)(_|$)',n):return 'NASCIMENTO'
    if re.search(r'(^|_)(idade|coidade|idadepcn)(_|$)',n):return 'IDADE'
    if re.search(r'(^|_)sexo(_|$)',n):return 'SEXO'
    if n in ('ap_munpcn','pa_munpcn','ap_munres'):return 'MUNICIPIO'
    if n in ('ap_coduni','pa_coduni','ap_cnes'):return 'CNES'
    return None
def write_tsv(path,rows,cols):
    tmp=path.with_suffix('.tmp')
    with tmp.open('w',newline='',encoding='utf-8') as f:
        w=csv.DictWriter(f,cols,delimiter='\t');w.writeheader();w.writerows(rows)
    os.replace(tmp,path)
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lake-root',default='/dados/abertos/suslabx')
    p.add_argument('--v2-run',default='med_traj_v2_go_sp_20261213')
    p.add_argument('--output',required=True,type=Path)
    p.add_argument('--from-comp',default='202501');p.add_argument('--to-comp',default='202608')
    p.add_argument('--input-root',type=Path,help='Explicit alternate root only if V2 native files were relocated')
    a=p.parse_args()
    os.umask(0o077);a.output.mkdir(parents=True,exist_ok=True,mode=0o700)
    if not all(re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',x) for x in (a.from_comp,a.to_comp)) or a.from_comp>a.to_comp:p.error('competencias invalidas')
    manifest_file=Path(a.lake_root)/'state'/'identity'/a.v2_run/'manifest.json'
    manifest=json.loads(manifest_file.read_text())
    cfg=manifest['config'];root=a.input_root or Path(cfg['root'])
    entries=[x for x in cfg['inputs'] if x[0] in ('AM','AQ','AR') and x[1] in ('GO','SP') and a.from_comp<=str(x[2])<=a.to_comp]
    if not entries:raise RuntimeError('Nenhum input APAC no manifesto para o intervalo')
    c=duckdb.connect()
    c.execute("SET threads=1");c.execute("SET memory_limit='4GB'");c.execute("SET preserve_insertion_order=false")
    results=[];files=[];problems=[];density=[]
    for i,(sub,uf,comp,relative,size,mtime) in enumerate(entries,1):
        path=root/relative;base=dict(subsistema=sub,uf=uf,competencia=comp)
        if not path.is_file():problems.append(dict(**base,arquivo=Path(relative).name,problema='AUSENTE'));continue
        st=path.stat()
        if not a.input_root and (st.st_size!=size or st.st_mtime_ns!=mtime):
            problems.append(dict(**base,arquivo=Path(relative).name,problema='ALTERADO_DESDE_V2'));continue
        src=f'read_parquet({ql(path)},hive_partitioning=false)'
        cols=[x[0] for x in c.execute(f'DESCRIBE SELECT * FROM {src}').fetchall()]
        selected=[(n,category(n)) for n in cols if category(n)]
        count=c.execute(f'SELECT count(*) FROM {src}').fetchone()[0]
        files.append(dict(**base,arquivo=Path(relative).name,registros=count,campos_detectados='|'.join(n for n,_ in selected)))
        # Count different data conditions, never the values. For CNS opaque text, "present" is not validation.
        for n,cat in selected:
            x=f'nullif(trim(cast({qi(n)} AS VARCHAR)),\'\')'
            filled=f'({x} IS NOT NULL AND NOT regexp_full_match({x},\'0+\'))'
            if cat=='CEP': valid=f"regexp_full_match({x}, '[0-9]{{8}}') AND {filled}"
            elif cat=='IDADE': valid=f"try_cast({x} AS INTEGER) BETWEEN 0 AND 120 AND {x} IS NOT NULL"
            elif cat=='SEXO': valid=f"upper({x}) IN ('M','F','1','2')"
            elif cat=='CNSPCN': valid=f"{filled} AND length({x})=15"
            elif cat=='NASCIMENTO': valid=f"{filled} AND (try_cast({x} AS DATE) IS NOT NULL OR try_strptime({x},'%Y%m%d') IS NOT NULL OR try_strptime({x},'%d%m%Y') IS NOT NULL)"
            elif cat=='CNES': valid=f"regexp_full_match({x},'[0-9]{{7}}') AND {filled}"
            else: valid=f"regexp_full_match({x},'[0-9]{{6,7}}') AND {filled}"
            # In CNS-present and CNS-absent strata, for the same physical file.
            cns=next((k for k,cc in selected if cc=='CNSPCN'),None)
            if cns:
                z=f"nullif(trim(cast({qi(cns)} AS VARCHAR)),'')"
                state=f"CASE WHEN {z} IS NULL OR regexp_full_match({z},'0+') THEN 'CNS_AUSENTE' ELSE 'CNS_PRESENTE' END"
            else:state="'CAMPO_CNS_AUSENTE'"
            sql=f"SELECT {state} estado,count(*) registros,count(*) FILTER(WHERE {filled}) preenchidos,count(*) FILTER(WHERE {valid}) plausiveis FROM {src} GROUP BY 1"
            for status,nrow,present,plausible in c.execute(sql).fetchall():
                results.append(dict(**base,arquivo=Path(relative).name,categoria=cat,campo=n,estado=status,registros=nrow,preenchidos=present,plausiveis=plausible))
        cep=next((k for k,cc in selected if cc=='CEP'),None)
        sex=next((k for k,cc in selected if cc=='SEXO'),None)
        age=next((k for k,cc in selected if cc=='IDADE'),None)
        auth=next((k for k in cols if k.lower()=='ap_autoriz'),None)
        if cep and sex and age:
            cp=f"trim(cast({qi(cep)} AS VARCHAR))"; sx=f"trim(cast({qi(sex)} AS VARCHAR))"
            ag=f"try_cast({qi(age)} AS INTEGER)"
            auth_count=f"count(DISTINCT {qi(auth)})" if auth else "NULL::BIGINT"
            query=f"""WITH cells AS (
            SELECT {cp} cep,{sx} sexo,floor({ag}/5)::INTEGER faixa,
              count(*) n,{auth_count} autor FROM {src}
              WHERE regexp_full_match({cp},'[0-9]{{8}}') AND NOT regexp_full_match({cp},'0+')
                AND {ag} BETWEEN 0 AND 120 AND {sx} IN ('M','F','1','2')
              GROUP BY 1,2,3)
            SELECT count(*),coalesce(sum(n),0),coalesce(max(n),0),coalesce(sum(n) FILTER(WHERE n>=100),0),
              max(autor),quantile_cont(n,.95) FROM cells"""
            cells,n,mx,dense,ma,p95=c.execute(query).fetchone()
            density.append(dict(**base,arquivo=Path(relative).name,celulas=cells,registros=n,max_registros_celula=mx,registros_celulas_100mais=dense,max_autorizacoes_celula=ma,p95_registros_por_celula=p95))
        if i%10==0 or i==len(entries): print(f'{i}/{len(entries)} arquivos',flush=True)
    cols=['subsistema','uf','competencia','arquivo','registros','campos_detectados']
    write_tsv(a.output/'arquivos.tsv',files,cols)
    write_tsv(a.output/'completude.tsv',results,['subsistema','uf','competencia','arquivo','categoria','campo','estado','registros','preenchidos','plausiveis'])
    write_tsv(a.output/'densidade_cep_arquivo.tsv',density,['subsistema','uf','competencia','arquivo','celulas','registros','max_registros_celula','registros_celulas_100mais','max_autorizacoes_celula','p95_registros_por_celula'])
    write_tsv(a.output/'problemas.tsv',problems,['subsistema','uf','competencia','arquivo','problema'])
    # Sum only the same field; per-field denominator tracks availability of that field in files.
    sums=defaultdict(lambda:[0,0,0])
    for r in results:
        k=tuple(r[x] for x in ('subsistema','uf','competencia','categoria','campo','estado'))
        for j,x in enumerate(('registros','preenchidos','plausiveis')):sums[k][j]+=r[x]
    out=[]
    for k,(n,v,q) in sorted(sums.items()):out.append(dict(zip(('subsistema','uf','competencia','categoria','campo','estado'),k),registros=n,preenchidos=v,plausiveis=q,pct_preenchidos=round(100*v/n,3) if n else None))
    write_tsv(a.output/'resumo.tsv',out,['subsistema','uf','competencia','categoria','campo','estado','registros','preenchidos','plausiveis','pct_preenchidos'])
    (a.output/'status.json').write_text(json.dumps({'status':'COMPLETO' if not problems else 'PARCIAL','arquivos_esperados':len(entries),'arquivos_lidos':len(files),'problemas':len(problems),'v2_manifest_sha256':hashlib.sha256(manifest_file.read_bytes()).hexdigest(),'alternate_root':bool(a.input_root),'observacao':'Plausibilidade por formato, não validade de pessoa. CEP/DOB ausentes no esquema não são imputados.'},indent=2))
    print(a.output/'status.json')
    if problems:sys.exit(2)
if __name__=='__main__':main()
