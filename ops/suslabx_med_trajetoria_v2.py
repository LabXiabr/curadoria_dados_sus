#!/usr/bin/env python3
"""MED_TRAJ: full pilot clinical episodes, source-token audit, supervised linkage.
All outputs private except explicitly aggregate reports. No production updates.
Requires DuckDB Python, pandas, numpy, scikit-learn, joblib; Linux flock.
"""
import os
for _key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[_key]='1'
import argparse, concurrent.futures as cf, csv, datetime as dt, fcntl, hashlib, json, math, re, shutil, sys, tempfile
from pathlib import Path
from collections import Counter, defaultdict
VERSION='med_traj_v2_go_sp'
UFS=('GO','SP')
EP_SHARDS=16
AUDIT_SHARDS=8
SPLITS={'FIT':(202406,202412,0,60),'CAL':(202412,202506,60,80),'TEST':(202506,202605,80,100)}
ALPHABET={123,124,125,126,127,199,226,228,233,252}
LISTS=('meds','cids','muns','cneses','rac','gest','flows','regimens','dose_patterns')
FEATURES=['routes','keys','rarity','ncand','sex_ok','birth_gap','birth_center_gap','age_residual','gap_months','same_mun','same_cnes','same_cid','same_med','same_race','same_gestor','same_flow','same_regimen','same_dose','jacc_mun','jacc_cnes','jacc_cid','jacc_med','last_first_cnes','last_first_mun','last_first_regimen','last_first_dose','log_qty_diff','weight_diff','height_diff','log_n_anchor','log_n_target','log_ep_anchor','nmonths_target','flow_log_n','flow_share','therapy_log_n','therapy_share','renewal_gap_diff','anchor_gap_sd','regimen_changes_diff','am_records_ratio','age_known','weight_known','height_known']

def log(s): print(f'[{dt.datetime.now():%Y-%m-%d %H:%M:%S}] {s}',flush=True)
def mi(s):
    s=str(s)
    if not re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',s): raise ValueError('competencia invalida: '+s)
    return int(s[:4])*12+int(s[4:])-1

def lit(s): return "'"+str(s).replace("'","''")+"'"
def rq(paths): return 'read_parquet(['+','.join(lit(x) for x in paths)+'],union_by_name=true,hive_partitioning=false)'
def atomic(p,data):
    p=Path(p);t=p.with_name(p.name+'.partial');t.write_text(json.dumps(data,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n',encoding='utf-8');os.replace(t,p)
def readj(p): return json.loads(Path(p).read_text())
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()
def save_tsv(p,rows):
    if not rows: atomic(p.with_suffix('.json'),[]);return
    cols=list(rows[0]);t=p.with_name(p.name+'.partial')
    with t.open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=cols,delimiter='\t');w.writeheader();w.writerows(rows)
    os.replace(t,p)
def conn(a,folder):
    import duckdb
    c=duckdb.connect();c.execute('SET threads=1');c.execute('SET preserve_insertion_order=false');c.execute('SET memory_limit='+lit(a.memory));c.execute('SET temp_directory='+lit(folder));return c

def export(c,p,sql):
    p=Path(p);c.execute(f'COPY ({sql}) TO {lit(p)} (FORMAT PARQUET,COMPRESSION ZSTD)').fetchall();return int(c.execute('SELECT count(*) FROM '+rq([p])).fetchall()[0][0])
def rows(c,sql):
    cur=c.execute(sql);cols=[d[0] for d in cur.description];return [dict(zip(cols,r)) for r in cur.fetchall()]
def valid_auth(col): return f"coalesce(regexp_full_match({col},'[0-9]{{1,15}}') AND regexp_matches({col},'[1-9]'),false)"
def clean(col,pattern): return f"CASE WHEN regexp_full_match(trim({col}),{lit(pattern)}) AND regexp_matches(trim({col}),'[1-9A-Z]') THEN trim({col}) END"
def age(col): return f'CASE WHEN try_cast({col} AS INTEGER) BETWEEN 0 AND 120 THEN try_cast({col} AS INTEGER) END'
def month(col): return f"CASE WHEN regexp_full_match({col},'20[0-9]{{2}}(0[1-9]|1[0-2])') THEN try_cast(substr({col},1,4) AS INTEGER)*12+try_cast(substr({col},5,2) AS INTEGER)-1 END"
def sex(col): return f"CASE upper(trim({col})) WHEN 'M' THEN 1 WHEN 'F' THEN 2 ELSE 0 END"
def list_agg(col): return f'list_sort(coalesce(list(DISTINCT {col}) FILTER(WHERE {col} IS NOT NULL),[]::VARCHAR[]))'
def list_union(col): return f'list_sort(list_distinct(flatten(list({col}))))'
def s_ok(b):
    cp={x['codepoint'] for x in b['perfil_codepoints']}
    dele=sum(x['registros_pa_com_caractere'] for x in b['perfil_codepoints'] if x['codepoint']==127)
    pr=sum(x['registros'] for x in b['perfil_formato'] if x['formato']=='CARACTERE_PROBLEMATICO')
    return cp<=ALPHABET and dele==pr

def commit_task(a,key,fn):
    dest=a.private/key
    if dest.exists():
        meta=readj(dest/'done.json')
        if meta['digest']!=a.digest: raise RuntimeError('checkpoint incompatível '+key)
        for f,v in meta['files'].items():
            if not (dest/f).is_file() or (dest/f).stat().st_size!=v: raise RuntimeError('arquivo divergente '+key+'/'+f)
        return meta['report']
    temp=Path(tempfile.mkdtemp(prefix='.'+key+'_',dir=a.private));spill=temp/'spill';spill.mkdir()
    try:
        log('START '+key+' memory='+a.memory)
        with conn(a,spill) as c: report=fn(c,temp)
        shutil.rmtree(spill,ignore_errors=True)
        files={p.name:p.stat().st_size for p in temp.iterdir() if p.is_file()}
        atomic(temp/'done.json',{'digest':a.digest,'files':files,'report':report});os.rename(temp,dest)
        return report
    finally:
        if temp.exists():shutil.rmtree(temp)

def is_oom(exc):
    return type(exc).__name__=='OutOfMemoryException' or 'Out of Memory Error' in str(exc)

def phase(a,name,keys,fn,workers=None):
    results={};retry=[];iterator=iter(keys);workers=workers or a.workers
    def record(k,value):
        results[k]=value;log(f'DONE {name}/{k} {len(results)}/{len(keys)}')
        atomic(a.report/'progresso.json',{'etapa':name,'concluidos':len(results),'total':len(keys),'run_id':a.run_id})
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        pending={}
        def submit():
            k=next(iterator,None)
            if k is not None:pending[ex.submit(fn,k)]=k
        for _ in range(workers):submit()
        while pending:
            done,_=cf.wait(pending,return_when=cf.FIRST_COMPLETED)
            for f in done:
                k=pending.pop(f)
                try:record(k,f.result())
                except Exception as exc:
                    if not is_oom(exc):raise
                    retry.append(k);log(f'OOM {name}/{k}; retry serial after phase')
            for _ in done:submit()
    if retry:
        old=a.memory;a.memory=a.fallback_memory
        try:
            for k in retry:record(k,fn(k))
        finally:a.memory=old
    atomic(a.report/(name+'.json'),{k:results[k] for k in sorted(results)});return results

# Monthly aggregates preserve full regimen and dose signatures, not simply last medication.
def monthly(c,temp,b,src):
    uf=b['uf'];m=mi(b['competencia']);allowed=b['per_row_alphabet'] if 'per_row_alphabet' in b else s_ok(b);full=b['exact_local'] if 'exact_local' in b else b['primary_months']==7
    p=rq([src/'eventos_pa.parquet']);r=rq([src/'referencias.parquet']);ap=rq([src/'eventos_apac.parquet'])
    is_candidate="formato IN ('TEXTO15_TRADUZIVEL','DECIMAL15','DECIMAL15_ZERO_INICIAL')"
    if allowed:is_candidate+=" OR formato='CARACTERE_PROBLEMATICO'"
    c.execute(f"""CREATE TEMP TABLE rm AS SELECT pa_autoriz AS auth,
     min(ref_fonte) FILTER(WHERE ref_fonte IS NOT NULL) ref_min,
     max(ref_fonte) FILTER(WHERE ref_fonte IS NOT NULL) ref_max,
     min(ref_fonte) FILTER(WHERE ({is_candidate}) AND temporal='EXATO_CMP' AND familia='PRIMARIA') exact_ref,
     min(ref_fonte) FILTER(WHERE ({is_candidate}) AND temporal IN ('EXATO_CMP','JANELA_CMP') AND familia='PRIMARIA') temporal_ref,
     bool_or(situacao='CONFLITO_CNSPCN') conflict,
     coalesce(sum(n_pa) FILTER(WHERE ({is_candidate}) AND temporal='EXATO_CMP' AND familia='PRIMARIA'),0)::BIGINT d1,
     coalesce(sum(n_pa) FILTER(WHERE ({is_candidate}) AND temporal='JANELA_CMP' AND familia='PRIMARIA'),0)::BIGINT d2,
     coalesce(sum(n_pa) FILTER(WHERE formato IN ('TEXTO15_TRADUZIVEL','DECIMAL15','DECIMAL15_ZERO_INICIAL') AND temporal='EXATO_CMP' AND familia='PRIMARIA'),0)::BIGINT strict_n,
     coalesce(sum(n_pa) FILTER(WHERE formato='CARACTERE_PROBLEMATICO' AND temporal='EXATO_CMP' AND familia='PRIMARIA'),0)::BIGINT del_n,
     sum(n_pa)::BIGINT nref FROM {r}
     WHERE pa_docorig IN ('P','S') AND {valid_auth('pa_autoriz')}
     AND {month('pa_cmp')} IS NOT NULL GROUP BY 1""")
    c.execute(f"""CREATE TEMP TABLE obs AS SELECT pa_autoriz auth,
      {month('pa_cmp')} cm,{age('pa_idade')} age,{sex('pa_sexo')} sx,
      {clean('pa_proc_id','[0-9]{10}')} med,
      {clean('upper(pa_cidpri)','[A-Z][0-9]{2}[A-Z0-9]?')} cid,
      {clean('upper(pa_cidsec)','[A-Z][0-9]{2}[A-Z0-9]?')} cid2,
      {clean('pa_munpcn','[0-9]{6,7}')} mun,
      {clean('pa_coduni','[0-9]{7}')} cnes,
      {clean('pa_racacor','[0-9]{1,2}')} race,
      {clean('pa_gestao','[0-9]{1,7}')} gestor,
      CASE WHEN try_cast(pa_qtdapr AS DOUBLE) BETWEEN 0 AND 100000000 THEN try_cast(pa_qtdapr AS DOUBLE) END qty
      FROM {p} WHERE pa_docorig IN ('P','S') AND {valid_auth('pa_autoriz')} AND {month('pa_cmp')} IS NOT NULL""")
    c.execute("""CREATE TEMP TABLE doses AS SELECT auth,med,sum(qty) qty FROM obs WHERE med IS NOT NULL GROUP BY 1,2""")
    c.execute("""CREATE TEMP TABLE reg AS SELECT auth,sha256(string_agg(med,'|' ORDER BY med)) regimen,
       sha256(string_agg(med||':'||coalesce(round(qty,2)::VARCHAR,'?'),'|' ORDER BY med)) dose_pattern FROM doses GROUP BY auth""")
    c.execute(f"""CREATE TEMP TABLE pa AS SELECT auth,count(*)::BIGINT n,min(cm) cm_first,max(cm) cm_last,
       min(age) amin,max(age) amax,min(cm) FILTER(WHERE age IS NOT NULL) age_first,max(cm) FILTER(WHERE age IS NOT NULL) age_last,
       max(cm-12*age-12) blo,min(cm-12*age) bhi,bit_or(sx) sx,
       {list_agg('med')} meds,list_sort(list_distinct(list_concat({list_agg('cid')},{list_agg('cid2')}))) cids,
       {list_agg('mun')} muns,{list_agg('cnes')} cneses,{list_agg('race')} rac,{list_agg('gestor')} gest,
       {list_agg("CASE WHEN mun IS NOT NULL AND cnes IS NOT NULL THEN mun||':'||cnes END")} flows,
       mode(mun ORDER BY mun) FILTER(WHERE mun IS NOT NULL) mun0,mode(cnes ORDER BY cnes) FILTER(WHERE cnes IS NOT NULL) cnes0,
       sum(qty) qty FROM obs GROUP BY auth""")
    c.execute(f"""CREATE TEMP TABLE am AS SELECT ap_autoriz auth,count(*)::BIGINT n_am,
     median(CASE WHEN try_cast(am_peso AS DOUBLE) BETWEEN 1 AND 400 THEN try_cast(am_peso AS DOUBLE) END) peso,
     median(CASE WHEN try_cast(am_altura AS DOUBLE) BETWEEN 30 AND 250 THEN try_cast(am_altura AS DOUBLE) END) altura,
     count(DISTINCT ap_dtinic) FILTER(WHERE nullif(trim(ap_dtinic),'') IS NOT NULL) datas_inicio,
     count(DISTINCT ap_dtfim) FILTER(WHERE nullif(trim(ap_dtfim),'') IS NOT NULL) datas_fim
     FROM {ap} WHERE ap_autoriz IN (SELECT auth FROM pa) GROUP BY 1""")
    if c.execute('SELECT count(*) FROM pa FULL JOIN rm USING(auth) WHERE pa.n IS DISTINCT FROM rm.nref').fetchall()[0][0]:raise RuntimeError('PA/referencias: grain mismatch')
    n=export(c,temp/'mensal.parquet',f"""SELECT {lit(uf)} uf,{m} m,pa.*,reg.regimen,reg.dose_pattern,am.* EXCLUDE(auth),
       rm.ref_min,rm.ref_max,rm.exact_ref,rm.temporal_ref,rm.conflict,rm.d1,rm.d2,rm.strict_n,rm.del_n,
       {str(full).lower()} full_window,{str(allowed).lower()} del_audit
       FROM pa JOIN rm USING(auth) LEFT JOIN reg USING(auth) LEFT JOIN am USING(auth)""")
    v=rows(c,'SELECT count(*) autoriz_mes,coalesce(sum(n),0)::BIGINT elegiveis,coalesce(sum(d1),0)::BIGINT candidatos_exatos,coalesce(sum(d2),0)::BIGINT candidatos_janela FROM '+rq([temp/'mensal.parquet']))[0]
    v.update(uf=uf,competencia=b['competencia'],registros_pa=b['registros'],del_audit=allowed,full_window=full)
    if v['elegiveis']!=b['registros']-sum(b['situacoes'].get(k,0) for k in ('NAO_APAC','AUTORIZ_INVALIDA','COMP_PA_INVALIDA')):raise RuntimeError('monthly accounting mismatch')
    return v

# A complete authorization is held together, including across train/test boundaries.
def episodes(c,temp,uf,monthly_paths,shard=None,timeline=None,target_lo=None):
    filters=[] if shard is None else [f'hash(auth)%{EP_SHARDS}={shard}']
    if timeline is not None:filters.append(f'auth IN (SELECT auth FROM {rq([timeline])} WHERE first_month>={target_lo})')
    where=' WHERE '+' AND '.join(filters) if filters else ''
    c.execute('CREATE TEMP VIEW mm AS SELECT * FROM '+rq(monthly_paths)+where)
    aggs=','.join(list_union(x)+' AS '+x for x in LISTS[:-2])
    c.execute(f"""CREATE TEMP TABLE e AS WITH seq AS (SELECT *,lag(regimen) OVER(PARTITION BY auth ORDER BY m) prev_reg,
        lag(m) OVER(PARTITION BY auth ORDER BY m) prev_m FROM mm), a AS (SELECT uf,auth,sha256(uf||':'||auth) eid,
       min(m) m0,max(m) m1,count(*)::INTEGER nm,sum(n)::BIGINT n,sum(coalesce(n_am,0))::BIGINT n_am,
       min(amin) amin,max(amax) amax,min(age_first) age_first,max(age_last) age_last,
       max(blo) blo,min(bhi) bhi,bit_or(sx) sx,{aggs},
       {list_agg('regimen')} regimens,{list_agg('dose_pattern')} dose_patterns,
       first(mun0 ORDER BY m) FILTER(WHERE mun0 IS NOT NULL) first_mun,last(mun0 ORDER BY m) FILTER(WHERE mun0 IS NOT NULL) last_mun,
       first(cnes0 ORDER BY m) FILTER(WHERE cnes0 IS NOT NULL) first_cnes,last(cnes0 ORDER BY m) FILTER(WHERE cnes0 IS NOT NULL) last_cnes,
       first(regimen ORDER BY m) FILTER(WHERE regimen IS NOT NULL) first_reg,last(regimen ORDER BY m) FILTER(WHERE regimen IS NOT NULL) last_reg,
       first(dose_pattern ORDER BY m) FILTER(WHERE dose_pattern IS NOT NULL) first_dose,last(dose_pattern ORDER BY m) FILTER(WHERE dose_pattern IS NOT NULL) last_dose,
       avg(qty) qty,median(peso) peso,median(altura) altura,
       count(*) FILTER(WHERE prev_reg IS NOT NULL AND regimen IS NOT NULL AND prev_reg<>regimen AND m-prev_m<=2)::INTEGER regimen_changes,
       sum(coalesce(datas_inicio,0))::BIGINT ap_start_obs,sum(coalesce(datas_fim,0))::BIGINT ap_end_obs,
       min(ref_min) rmin,max(ref_max) rmax,bool_or(conflict) conflict,
       min(exact_ref) FILTER(WHERE full_window) anchor_ref,
       sum(d1)::BIGINT d1,sum(d2)::BIGINT d2,
       sum(strict_n) FILTER(WHERE full_window) AS strict_n,sum(del_n) FILTER(WHERE full_window) AS del_n,
       sum(n) FILTER(WHERE ref_min IS NULL AND NOT conflict) AS sem_ref
       FROM seq GROUP BY uf,auth), b AS (SELECT *,
        CASE WHEN conflict OR (rmin IS NOT NULL AND rmin<>rmax) THEN 'CONFLITO_AUTORIZ'
             WHEN m1-m0>11 OR m1-m0+1-nm>2 THEN 'AUTORIZ_LONGA_OU_FRAGMENTADA'
             WHEN sx=3 OR (blo>bhi+1) THEN 'INCOMPATIVEL'
             WHEN anchor_ref IS NOT NULL AND rmin=rmax AND anchor_ref=rmin AND sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL THEN 'REF_EXATA_PROVISORIA'
             WHEN rmin IS NULL AND NOT conflict AND sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL THEN 'SEM_REFERENCIA'
             ELSE 'REVISAR' END estado FROM a)
       SELECT *,CASE WHEN estado='REF_EXATA_PROVISORIA' THEN anchor_ref END ref,
       CASE WHEN coalesce(strict_n,0)>0 THEN 'ESTRITA_FORMATO_V2' ELSE 'DEL_ALFABETO' END AS ref_modo FROM b""")
    n=export(c,temp/'episodios.parquet','SELECT * FROM e')
    result=rows(c,'SELECT estado,count(*) episodios,sum(n)::BIGINT registros,sum(nm)::BIGINT meses FROM e GROUP BY estado ORDER BY estado')
    return {'uf':uf,'shard':shard,'episodios':n,'contagem':result}

# Global consistency on the opaque token; does not assert true identity or DBF fidelity.
def audit(c,temp,episode_paths,shard=None):
    where=' WHERE ref IS NOT NULL' if shard is None else f' WHERE ref IS NOT NULL AND hash(ref)%{AUDIT_SHARDS}={shard}'
    c.execute('CREATE TEMP VIEW ee AS SELECT * FROM '+rq(episode_paths)+where)
    c.execute("""CREATE TEMP TABLE g AS SELECT ref,count(*)::BIGINT ne,sum(n)::BIGINT n,
        count(DISTINCT uf)::INTEGER nu_fs,bit_or(sx) sx,max(blo) blo,min(bhi) bhi,min(m0) m0,max(m1) m1,
        bool_or(ref_modo='ESTRITA_FORMATO_V2') tem_estrita,
        bool_or(ref_modo='DEL_ALFABETO') tem_del
        FROM ee WHERE ref IS NOT NULL GROUP BY ref""")
    export(c,temp/'auditoria.parquet',"SELECT *,sx IN (1,2) AND blo<=bhi+1 AS ok FROM g")
    return {'tokens':rows(c,"SELECT CASE WHEN sx NOT IN (1,2) OR blo>bhi+1 THEN 'INCONSISTENTE' ELSE 'COERENTE' END estado, count(*) tokens,sum(ne)::BIGINT episodios,sum(n)::BIGINT registros,count(*) FILTER(WHERE nu_fs>1) multi_uf,count(*) FILTER(WHERE tem_estrita) com_estrita,count(*) FILTER(WHERE tem_del) com_del FROM g GROUP BY 1 ORDER BY 1")}

# Cross-blocking on selective keys. Keys contain no token or authorization as features.
def keys_sql(table,idcol,year_expand,restrict=False):
    # All routes use plausible birth center and sex; sparse cross-product bounded at 3 values per list.
    # Keys from full sets; 3 stable sorted elements per list are a recall/cost compromise.
    birth='CAST(floor((blo+bhi)/24.0) AS INTEGER)'
    core=f"SELECT {idcol} id,sx,{birth} byear,first_mun,last_mun,first_cnes,last_cnes,meds,cids,regimens,flows FROM {table} WHERE sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL"
    variants=[("MC","x||':'||y","unnest(list_distinct(list_filter([first_mun,last_mun],lambda x: x IS NOT NULL))) AS t(x),unnest(list_distinct(list_filter([first_cnes,last_cnes],lambda x: x IS NOT NULL))) AS u(y)"),
        ("MD","x||':'||y","unnest(list_distinct(list_filter([first_mun,last_mun],lambda x: x IS NOT NULL))) AS t(x),unnest(list_slice(meds,1,3)) AS u(y)"),
        ("CD","x||':'||y","unnest(list_distinct(list_filter([first_cnes,last_cnes],lambda x: x IS NOT NULL))) AS t(x),unnest(list_slice(cids,1,3)) AS u(y)"),
        ("CM","x||':'||y","unnest(list_distinct(list_filter([first_cnes,last_cnes],lambda x: x IS NOT NULL))) AS t(x),unnest(list_slice(meds,1,3)) AS u(y)"),
        ("FR","x||':'||y","unnest(list_slice(flows,1,3)) AS t(x),unnest(list_slice(regimens,1,3)) AS u(y)")]
    parts=[]
    for route,expr,join in variants:
        parts.append(f"SELECT id,{lit(route)} rota,sx,byear,{expr} valor FROM src,{join}")
    exp='CROSS JOIN (VALUES (-1),(0),(1)) AS d(delta)' if year_expand else 'CROSS JOIN (VALUES (0)) AS d(delta)'
    query=f"WITH src AS ({core}), k AS ({' UNION ALL '.join(parts)}), expanded AS (SELECT id,rota,rota||':'||sx::VARCHAR||':'||(byear+delta)::VARCHAR||':'||valor chave FROM k {exp} WHERE valor IS NOT NULL) SELECT DISTINCT id,rota,chave FROM expanded"
    return query+(' WHERE chave IN (SELECT chave FROM tk)' if restrict else '')

def pair_features():
    def eq(x,y): return f'coalesce(({x}={y})::INTEGER,0)'
    def overlap(x,y):return f'list_count(list_intersect({x},{y}))'
    def has(x,y):return f'({overlap(x,y)}>0)::INTEGER'
    def jacc(x,y):return f'coalesce({overlap(x,y)}::DOUBLE/nullif(list_count({x})+list_count({y})-{overlap(x,y)},0),0)'
    f={'routes':'r.routes','keys':'r.nkeys','rarity':'r.rarity','ncand':'r.ncand','sex_ok':eq('p.sx','t.sx'),
    'birth_gap':'greatest(p.blo-t.bhi,t.blo-p.bhi,0)','birth_center_gap':'abs((p.blo+p.bhi)-(t.blo+t.bhi))/2.0',
    'age_residual':'abs(12*(greatest(p.amax,t.amax)-least(p.amin,t.amin))-(greatest(p.age_last,t.age_last)-least(p.age_first,t.age_first)))',
    'gap_months':'greatest(t.m0-p.m1,0)','last_first_cnes':eq('p.last_cnes','t.first_cnes'),'last_first_mun':eq('p.last_mun','t.first_mun'),
    'last_first_regimen':eq('p.last_reg','t.first_reg'),'last_first_dose':eq('p.last_dose','t.first_dose'),
    'log_qty_diff':'abs(ln(1+coalesce(p.qty,0))-ln(1+coalesce(t.qty,0)))','weight_diff':'abs(p.peso-t.peso)','height_diff':'abs(p.altura-t.altura)',
    'log_n_anchor':'ln(1+p.n)','log_n_target':'ln(1+t.n)','log_ep_anchor':'ln(1+p.ne)','nmonths_target':'t.nm',
    'flow_log_n':'ln(1+coalesce(fl.n,0))','flow_share':'coalesce(fl.n::DOUBLE/nullif(fl.total,0),0)',
    'therapy_log_n':'ln(1+coalesce(th.n,0))','therapy_share':'coalesce(th.n::DOUBLE/nullif(th.total,0),0)',
    'renewal_gap_diff':'abs(t.m0-p.m1-p.gap_avg)','anchor_gap_sd':'p.gap_sd',
    'regimen_changes_diff':'abs(p.change_avg-t.regimen_changes::DOUBLE/greatest(t.nm,1))',
    'am_records_ratio':'abs(ln(1+p.n_am::DOUBLE/greatest(p.n,1))-ln(1+t.n_am::DOUBLE/greatest(t.n,1)))',
    'age_known':'(p.amin IS NOT NULL AND t.amin IS NOT NULL)::INTEGER','weight_known':'(p.peso IS NOT NULL AND t.peso IS NOT NULL)::INTEGER','height_known':'(p.altura IS NOT NULL AND t.altura IS NOT NULL)::INTEGER'}
    for n,l in [('mun','muns'),('cnes','cneses'),('cid','cids'),('med','meds'),('race','rac'),('gestor','gest'),('flow','flows'),('regimen','regimens'),('dose','dose_patterns')]:f['same_'+n]=has('p.'+l,'t.'+l)
    for n,l in [('mun','muns'),('cnes','cneses'),('cid','cids'),('med','meds')]:f['jacc_'+n]=jacc('p.'+l,'t.'+l)
    if set(f)!=set(FEATURES):raise RuntimeError('feature map mismatch')
    return ','.join(f'coalesce(CAST(({f[n]}) AS DOUBLE),-1.0) AS {n}' for n in FEATURES)

def candidate_stage(c,temp,a,uf,z,ep_path,au_path):
    eps=ep_path if isinstance(ep_path,list) else [ep_path];aus=au_path if isinstance(au_path,list) else [au_path]
    c.execute('CREATE TEMP VIEW e AS SELECT * FROM '+rq(eps))
    c.execute('CREATE TEMP VIEW g AS SELECT * FROM '+rq(aus))
    # Global audit is label QC only. Profiles never use target/future episodes.
    real=z=='REAL'
    if real:cut=mi(202506);end=mi(202608);where='TRUE';open_cond='TRUE'
    else:
        d,e,lo,hi=SPLITS[z];cut,end=mi(d),mi(e)
        where=f"hash('split_v1:'||e.ref)%100 BETWEEN {lo} AND {hi-1}"
        open_cond="hash('open_v1:'||e.ref)%5<>0"
    c.execute(f"""CREATE TEMP TABLE anc AS SELECT e.* FROM e JOIN g USING(ref)
       WHERE g.ok AND e.m1<={cut} AND {where} AND {open_cond}""")
    c.execute('CREATE TEMP TABLE known_refs AS SELECT DISTINCT ref FROM anc')
    if real:
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT e.*,false AS known
          FROM e WHERE estado='SEM_REFERENCIA' AND m0>{cut} AND m1<={end}
          ORDER BY hash('real_v1:'||eid),eid LIMIT {a.real_cap}""")
    else:
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT e.*,p.ref IS NOT NULL AS known
         FROM e JOIN g USING(ref) LEFT JOIN known_refs p USING(ref)
         WHERE g.ok AND e.m0>{cut} AND e.m1<={end} AND {where}
         ORDER BY hash('target_v1:'||e.eid),e.eid LIMIT {a.episode_cap}""")
    # Build keys from anchor episodes (not future target data) then cap key frequency.
    c.execute('CREATE TEMP TABLE tk AS '+keys_sql('tar','eid',True))
    c.execute('CREATE TEMP TABLE ak AS '+keys_sql('anc','ref',False,restrict=True))
    c.execute(f'CREATE TEMP TABLE kfreq AS SELECT chave,count(*)::BIGINT nf FROM ak GROUP BY chave HAVING count(*)<={a.max_freq}')
    c.execute(f"""CREATE TEMP TABLE ranks AS WITH m AS (SELECT t.id eid,k.id ref,count(DISTINCT t.rota)::INTEGER routes,
      count(DISTINCT t.chave)::INTEGER nkeys,min(f.nf)::BIGINT rarity FROM tk t JOIN kfreq f USING(chave) JOIN ak k USING(chave) GROUP BY 1,2)
      SELECT *,count(*) OVER(PARTITION BY eid) ncand,row_number() OVER(PARTITION BY eid ORDER BY routes DESC,nkeys DESC,rarity,ref) rn FROM m""")
    c.execute(f"""CREATE TEMP TABLE prof AS WITH seq AS (
      SELECT *,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m
      FROM anc WHERE ref IN (SELECT ref FROM ranks WHERE rn<={a.max_candidates}))
      SELECT ref,count(*)::BIGINT ne,sum(n)::BIGINT n,max(m1) m1,sum(n_am)::BIGINT n_am,
      avg(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_avg,
      stddev_pop(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_sd,
      avg(regimen_changes::DOUBLE/greatest(nm,1)) change_avg,
      min(amin) amin,max(amax) amax,min(age_first) age_first,max(age_last) age_last,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,
      {','.join(list_union(x)+' AS '+x for x in LISTS)},
      last(last_mun ORDER BY m1,eid) FILTER(WHERE last_mun IS NOT NULL) last_mun,
      last(last_cnes ORDER BY m1,eid) FILTER(WHERE last_cnes IS NOT NULL) last_cnes,
      last(last_reg ORDER BY m1,eid) FILTER(WHERE last_reg IS NOT NULL) last_reg,
      last(last_dose ORDER BY m1,eid) FILTER(WHERE last_dose IS NOT NULL) last_dose,
      avg(qty) qty,median(peso) peso,median(altura) altura FROM seq GROUP BY ref""")
    c.execute(f"""CREATE TEMP TABLE flow AS WITH x AS (SELECT ref,first_mun mun,first_cnes dst,lag(last_cnes) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT mun,src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE mun IS NOT NULL AND src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2,3)
       SELECT *,sum(n) OVER(PARTITION BY mun,src) total FROM v""")
    c.execute("""CREATE TEMP TABLE therapy AS WITH x AS (SELECT ref,first_reg dst,lag(last_reg) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2)
       SELECT *,sum(n) OVER(PARTITION BY src) total FROM v""")
    export(c,temp/'targets.parquet',f"""SELECT t.eid,t.ref AS truth,t.known,t.ref_modo,t.n,
      count(r.ref)::BIGINT ncand,coalesce(bool_or(r.ref=t.ref),false) in_block,
      coalesce(bool_or(r.ref=t.ref AND r.rn<={a.max_candidates}),false) retained
      FROM tar t LEFT JOIN ranks r USING(eid) GROUP BY t.eid,t.ref,t.known,t.ref_modo,t.n""")
    n=export(c,temp/'pairs.parquet',f"""SELECT r.eid,r.ref,(r.ref=t.ref)::INTEGER y,{pair_features()}
      FROM ranks r JOIN tar t USING(eid) JOIN prof p ON r.ref=p.ref
      LEFT JOIN flow fl ON fl.mun=t.first_mun AND fl.src=p.last_cnes AND fl.dst=t.first_cnes
      LEFT JOIN therapy th ON th.src=p.last_reg AND th.dst=t.first_reg
      WHERE r.rn<={a.max_candidates}""")
    cov=rows(c,'SELECT known,count(*) episodios,sum(n)::BIGINT registros,count(*) FILTER(WHERE in_block) in_block,count(*) FILTER(WHERE retained) retained,count(*) FILTER(WHERE ncand>0) com_cand,count(*) FILTER(WHERE ncand>'+str(a.max_candidates)+') truncados FROM '+rq([temp/'targets.parquet'])+' GROUP BY known ORDER BY known')
    counts=rows(c,'SELECT y,count(*) pares FROM '+rq([temp/'pairs.parquet'])+' GROUP BY y ORDER BY y')
    return {'uf':uf,'split':z,'pares':n,'cobertura':cov,'classes':counts,'ancoras':c.execute('SELECT count(*) FROM known_refs').fetchall()[0][0]}

# Model scoring, rule evaluation, open-set calibration. Scores are rankings, not probabilities of identity.
def wilson(x,n,z=1.959963984540054):
    if n==0:return (0.0,1.0)
    p=x/n;d=1+z*z/n;mid=(p+z*z/(2*n))/d;half=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d
    return max(0.0,mid-half),min(1.0,mid+half)

def rule_mask(df):
    return ((df.ncand<=df.attrs['max_candidates'])&(df.routes>=3)&(df.sex_ok==1)&(df.birth_gap==0)&
            (df.same_mun==1)&(df.same_cnes==1)&(df.same_cid==1)&(df.same_med==1)&
            (df.same_regimen==1)&(df.last_first_regimen==1)&(df.same_dose==1)&(df.gap_months<=6))

def model_task(c,temp,a):
    import numpy as np, joblib, sklearn
    from sklearn.ensemble import HistGradientBoostingClassifier
    p=[a.private/f'pairs_FIT_{u}'/'pairs.parquet' for u in UFS]
    sql=','.join(FEATURES)
    frames=[];counts={}
    for y,cap in ((1,300000),(0,1500000)):
        d=c.execute(f"SELECT {sql},y FROM {rq(p)} WHERE y={y} ORDER BY hash(eid||ref) LIMIT {cap}").fetchdf()
        frames.append(d);counts[str(y)]=len(d)
    if min(counts.values())<100:
        return {'fit':False,'classes':counts,'reason':'insufficient labeled pairs'}
    import pandas as pd
    df=pd.concat(frames,ignore_index=True);del frames
    x=df[FEATURES].to_numpy(dtype=np.float32);y=df.y.to_numpy(dtype=np.int8);del df
    w=np.where(y==1,1.0, max(0.05,min(1.0,counts['1']*3/max(counts['0'],1))))
    model=HistGradientBoostingClassifier(max_iter=180,learning_rate=.08,max_leaf_nodes=31,min_samples_leaf=60,l2_regularization=1.,random_state=7319,early_stopping=False)
    model.fit(x,y,sample_weight=w)
    joblib.dump({'version':VERSION,'features':FEATURES,'model':model},temp/'model.joblib',compress=3)
    return {'fit':True,'classes':counts,'features':FEATURES,'sklearn':sklearn.__version__}

def score_task(c,temp,a,z,uf):
    import numpy as np, pandas as pd, joblib
    src=a.private/f'pairs_{z}_{uf}'
    tar=c.execute('SELECT * FROM '+rq([src/'targets.parquet'])).fetchdf()
    df=c.execute('SELECT * FROM '+rq([src/'pairs.parquet'])).fetchdf()
    df.attrs['max_candidates']=a.max_candidates
    tar['rule_ref']=None;tar['best_ref']=None;tar['score']=np.nan;tar['margin']=np.nan
    if len(df):
        rr=df.loc[rule_mask(df),['eid','ref']].copy()
        if len(rr):
            rr=rr.loc[~rr.eid.duplicated(keep=False)].set_index('eid')['ref']
            tar['rule_ref']=tar.eid.map(rr)
        model_path=a.private/'model'/'model.joblib'
        if model_path.exists():
            model=joblib.load(model_path)['model']
            arr=np.empty(len(df),dtype=np.float32)
            for start in range(0,len(df),100000):
                sl=slice(start,start+100000)
                arr[sl]=model.predict_proba(df.iloc[sl][FEATURES].to_numpy(dtype=np.float32))[:,1]
            df['score']=arr
            df.sort_values(['eid','score','ref'],ascending=[True,False,True],kind='mergesort',inplace=True)
            top=df.drop_duplicates('eid',keep='first').set_index('eid')
            second=df.loc[df.groupby('eid',sort=False).cumcount()==1].set_index('eid')['score']
            tar['best_ref']=tar.eid.map(top.ref);tar['score']=tar.eid.map(top.score)
            tar['margin']=tar['score']-tar.eid.map(second).fillna(0.0)
    tar['uf']=uf;tar['split']=z
    c.register('scores_df',tar)
    export(c,temp/'scores.parquet','SELECT * FROM scores_df')
    return {'uf':uf,'split':z,'episodios':len(tar),'com_regra':int(tar.rule_ref.notna().sum()),'pontuados':int(tar.best_ref.notna().sum())}

def metrics(df,mask,ref_col):
    n=len(df);known=df.known.astype(bool);accepted=df.loc[mask].copy()
    accepted['correct']=accepted[ref_col].eq(accepted.truth)&accepted.known.astype(bool)
    correct=int(accepted.correct.sum());na=len(accepted);nk=int(known.sum());nu=n-nk
    # Group by the observed opaque source token, not by rows or pair counts.
    groups=accepted.groupby('truth',dropna=True).correct.all()
    ng=len(groups);good=int(groups.sum());lo,hi=wilson(good,ng)
    unknown=df.loc[~known,['truth']].copy();unknown['accepted']=mask.loc[unknown.index].astype(bool)
    ug=unknown.groupby('truth',dropna=True).accepted.any();ubad=int(ug.sum());un=len(ug);ulo,uhi=wilson(ubad,un)
    return {'episodios':n,'conhecidos':nk,'sem_ancora':nu,'aceitos':na,'corretos':correct,
      'precisao':correct/na if na else None,'recall_conhecidos':correct/nk if nk else None,
      'grupos_aceitos':ng,'grupos_todos_corretos':good,'ic95_grupo_inf':lo,'ic95_grupo_sup':hi,
      'grupos_sem_ancora':un,'grupos_sem_ancora_aceitos':ubad,'ic95_sem_ancora_sup':uhi}

def acceptance(df,method,thr,margin,maxcand):
    if method=='REGRA':return df.rule_ref.notna() & (df.ncand<=maxcand)
    return df.best_ref.notna() & (df.ncand<=maxcand) & (df.score>=thr) & (df.margin>=margin)

def gate(m,a):
    return (m['grupos_aceitos']>=a.min_groups and m['grupos_sem_ancora']>=a.min_groups and
            m['ic95_grupo_inf']>=a.target_precision and m['ic95_sem_ancora_sup']<=a.max_unknown)

def calibrate(c,temp,a):
    import pandas as pd
    all_grid=[];chosen=[];tests=[];proposals=[];quality=[]
    for uf in UFS:
        cal=c.execute('SELECT * FROM '+rq([a.private/f'score_CAL_{uf}'/'scores.parquet'])).fetchdf()
        test=c.execute('SELECT * FROM '+rq([a.private/f'score_TEST_{uf}'/'scores.parquet'])).fetchdf()
        real=c.execute('SELECT * FROM '+rq([a.private/f'score_REAL_{uf}'/'scores.parquet'])).fetchdf()
        for method in ('REGRA','ML'):
            col='rule_ref' if method=='REGRA' else 'best_ref'
            grid=[(0.,0.)] if method=='REGRA' else [(t,m) for t in (.50,.70,.80,.90,.95,.97,.98,.99,.995,.999) for m in (.02,.05,.10,.15,.25,.40)]
            trials=[]
            for thr,margin in grid:
                v=metrics(cal,acceptance(cal,method,thr,margin,a.max_candidates),col)
                rec={'uf':uf,'metodo':method,'score_min':thr,'margem_min':margin,**v,'aprovado_cal':gate(v,a)}
                trials.append(rec);all_grid.append(rec)
            good=[v for v in trials if v['aprovado_cal']]
            # Diagnostic fallback is clearly flagged and cannot authorize a proposal.
            pick=max(good or trials,key=lambda v:(v['corretos'] if good else v['ic95_grupo_inf'],v['corretos'],v['aceitos']))
            thr,margin=pick['score_min'],pick['margem_min'];mask=acceptance(test,method,thr,margin,a.max_candidates)
            tm=metrics(test,mask,col);ok=bool(pick['aprovado_cal'] and gate(tm,a))
            chosen.append({'uf':uf,'metodo':method,'score_min':thr,'margem_min':margin,'aprovado_cal':bool(pick['aprovado_cal']),'aprovado_teste':gate(tm,a),'aprovado_ambos':ok})
            tests.append({'uf':uf,'metodo':method,'score_min':thr,'margem_min':margin,**tm,'aprovado_ambos':ok})
            for modo,sub in test.groupby('ref_modo',dropna=False):
                quality.append({'uf':uf,'metodo':method,'formato_ref':str(modo),**metrics(sub,mask.loc[sub.index],col)})
            rm=acceptance(real,method,thr,margin,a.max_candidates);r=real.loc[rm,['eid','n',col,'score','margin']].copy()
            r.rename(columns={col:'ref_candidata'},inplace=True);r['metodo']=method;r['uf']=uf;r['gate_experimental']=ok
            # Keep only aggregate counts in report. The individual table stays private.
            if len(r):
                c.register('proposal_df',r);export(c,temp/f'propostas_{uf}_{method}.parquet','SELECT * FROM proposal_df');c.unregister('proposal_df')
            proposals.append({'uf':uf,'metodo':method,'episodios_amostrados':len(real),'registros_amostrados':int(real.n.sum()),'candidatos_na_regra_ou_limiar':len(r),'registros_candidatos':int(r.n.sum()),'aprovado_ambos':ok,'atribuidos':0})
    return {'grade_calibracao':all_grid,'limiares':chosen,'teste_final':tests,'teste_por_formato':quality,'propostas_reais':proposals,'aplicados':0}

# Synthetic integration test exercises the full SQL path and actual Parquet schemas.
# Scikit-learn training mechanics get an additional small synthetic smoke test.
def selftest(a):
    import numpy as np, pandas as pd, sklearn
    from sklearn.ensemble import HistGradientBoostingClassifier
    from types import SimpleNamespace
    with tempfile.TemporaryDirectory(prefix='med_traj_test_') as td:
        root=Path(td);spill=root/'spill';spill.mkdir()
        eps=[]
        for comp,auth,ref,fmt in [('202405','1','a'*64,'TEXTO15_TRADUZIVEL'),('202406','2','b'*64,'CARACTERE_PROBLEMATICO'),('202407','3','a'*64,'TEXTO15_TRADUZIVEL'),('202408','4',None,'NAO_APLICAVEL')]:
            src=root/comp;src.mkdir();out=src/'out';out.mkdir()
            with conn(a,spill) as c:
                # Two PA rows per authorization, corresponding to two approved drugs.
                df=pd.DataFrame({'pa_docorig':['P','S'],'pa_autoriz':[auth]*2,'pa_cmp':[comp]*2,'pa_idade':['40']*2,
                   'pa_sexo':['F']*2,'pa_proc_id':['0601010001','0601010002'],'pa_cidpri':['M059']*2,'pa_cidsec':['I10']*2,
                   'pa_munpcn':['123456']*2,'pa_coduni':['1234567']*2,'pa_racacor':['01']*2,'pa_gestao':['123456']*2,'pa_qtdapr':['30','60']})
                c.register('df',df);export(c,src/'eventos_pa.parquet','SELECT * FROM df');c.unregister('df')
                r=pd.DataFrame({'pa_docorig':['P','S'],'pa_autoriz':[auth]*2,'pa_cmp':[comp]*2,'n_pa':[1,1],
                   'ref_fonte':pd.Series([ref,ref],dtype='string'),'formato':[fmt]*2,'temporal':['EXATO_CMP' if ref else 'NAO_APLICAVEL']*2,
                   'familia':['PRIMARIA' if ref else 'NAO_APLICAVEL']*2,'situacao':['FORMATO_EM_REVISAO' if fmt=='CARACTERE_PROBLEMATICO' else 'CANDIDATO_EXATO' if ref else 'APAC_SEM_CNSPCN']*2})
                c.register('rdf',r);export(c,src/'referencias.parquet','SELECT * FROM rdf');c.unregister('rdf')
                am=pd.DataFrame({'ap_autoriz':[auth],'am_peso':['65'],'am_altura':['165'],'ap_dtinic':['20240501'],'ap_dtfim':['20240731']})
                c.register('amdf',am);export(c,src/'eventos_apac.parquet','SELECT * FROM amdf');c.unregister('amdf')
                b={'uf':'PR','competencia':comp,'registros':2,'situacoes':{},'primary_months':7,
                   'perfil_codepoints':[{'codepoint':127,'registros_pa_com_caractere':2}] if fmt=='CARACTERE_PROBLEMATICO' else [],
                   'perfil_formato':[{'formato':fmt,'registros':2}]}
                v=monthly(c,out,b,src);assert v['elegiveis']==2;eps.append(out/'mensal.parquet')
        with conn(a,spill) as c:
            out=root/'ep';out.mkdir();v=episodes(c,out,'PR',eps);assert v['episodios']==4
        with conn(a,spill) as c:
            out2=root/'audit';out2.mkdir();au=audit(c,out2,[out/'episodios.parquet']);assert sum(x['tokens'] for x in au['tokens'])==2
        with conn(a,spill) as c:
            # Synthetic forced fold covers both identities and tests key/feature SQL.
            c.execute('CREATE TEMP TABLE aa AS SELECT *,1 AS nu_fs FROM '+rq([out/'episodios.parquet'])+' WHERE ref IS NOT NULL AND m0<='+str(mi(202406)))
            c.execute('CREATE TEMP TABLE tt AS SELECT * FROM '+rq([out/'episodios.parquet'])+' WHERE m0='+str(mi(202407)))
            c.execute('CREATE TEMP TABLE kk AS '+keys_sql('aa','ref',False));assert c.execute('SELECT count(*) FROM kk').fetchall()[0][0]>0
            c.execute('CREATE TEMP TABLE tk AS '+keys_sql('tt','eid',True));assert c.execute('SELECT count(*) FROM tk').fetchall()[0][0]>0
            c.execute('CREATE TEMP VIEW p AS SELECT *,1 AS ne,2.0 AS gap_avg,1.0 AS gap_sd,0.0 AS change_avg FROM aa')
            c.execute('CREATE TEMP TABLE r AS SELECT 5 AS routes,5 AS nkeys,1 AS rarity,1 AS ncand')
            c.execute('CREATE TEMP TABLE fl AS SELECT 2 AS n,3 AS total')
            c.execute('CREATE TEMP TABLE th AS SELECT 3 AS n,4 AS total')
            c.execute('SELECT '+pair_features()+' FROM r CROSS JOIN p CROSS JOIN tt t CROSS JOIN fl CROSS JOIN th').fetchall()
        # Execute actual candidate stage (including SQL for all folds, possible empty target).
        for z in ('FIT','REAL'):
            with conn(a,spill) as c:
                dest=root/z;dest.mkdir();candidate_stage(c,dest,SimpleNamespace(episode_cap=100,real_cap=100,max_freq=64,max_candidates=32),'PR',z,root/'ep'/'episodios.parquet',root/'audit'/'auditoria.parquet')
    lo,_=wilson(500,500);assert lo>.99
    assert not s_ok({'perfil_codepoints':[{'codepoint':65533,'registros_pa_com_caractere':1}],'perfil_formato':[]})
    rng=np.random.default_rng(42);X=rng.normal(size=(400,len(FEATURES))).astype('float32');y=(X[:,0]+X[:,1]>0).astype('int8')
    mdl=HistGradientBoostingClassifier(max_iter=10,random_state=42).fit(X,y);assert mdl.predict_proba(X[:2]).shape==(2,2)
    log('SELFTEST_OK: Parquet, monthly grain, authorization, global audit, blocking, features, model')


# V2: use same-file-month, same service competence AM evidence only for labels.
# No future +/-3 month evidence in a historical anchor. All other APAC families
# observed in that file month participate in conflict detection.
APACS=set("AB ABO ACF AD AM AMP AN AQ AR ATD".split())
PA_REQUIRED="pa_proc_id pa_docorig pa_autoriz pa_cmp".split()
PA_FIELDS=PA_REQUIRED+"pa_idade pa_sexo pa_cidpri pa_cidsec pa_munpcn pa_coduni pa_racacor pa_gestao pa_qtdapr".split()
AP_REQUIRED="ap_autoriz ap_cmp ap_cnspcn".split()
AM_FIELDS=AP_REQUIRED+"am_peso am_altura ap_dtinic ap_dtfim".split()
RAW_PATTERN="[0-9âäÇüé"+chr(127)+"|{}~]{15}"
ANCHOR_MONTHS=36
FOLDS=("FIT_A","FIT_B","GATE","GATE_GAP","CAL","CAL_GAP","TEST","TEST_GAP","LATE","REAL")

def ym(m):return f"{m//12:04d}{m%12+1:02d}"

def file_stat(p):
    q=Path(p).stat()
    return (q.st_size,q.st_mtime_ns)

def check_files(entries):
    for path,size,mtime in entries:
        if file_stat(path)!=(size,mtime):raise RuntimeError("input changed: "+str(path))

def native_inventory(root,lo,hi):
    inv=defaultdict(list);seen=set()
    for f in sorted(root.rglob("*.parquet")):
        rel=f.relative_to(root)
        sub=rel.parts[0].upper()
        if sub not in APACS|{"PA"}:continue
        parts=dict(x.split("=",1) for x in rel.parts[:-1] if "=" in x)
        uf=parts.get("uf","").upper();comp=parts.get("competencia","")
        if uf not in UFS:continue
        if not re.fullmatch(r"20\d{2}(0[1-9]|1[0-2])",comp):
            raise RuntimeError("invalid partition: "+str(rel))
        m=mi(comp)
        if not lo<=m<=hi:continue
        key=(sub,uf,m,f.name.lower())
        if key in seen:raise RuntimeError("duplicate DBC source: "+str(key))
        seen.add(key)
        inv[(sub,uf,m)].append((str(f.resolve()),*file_stat(f)))
    return inv

def native_union(c,entries,fields,required,allow_skip=False):
    parts=[];missing=0
    for path,_,_ in entries:
        cols={r[0].lower() for r in c.execute("DESCRIBE SELECT * FROM "+rq([path])).fetchall()}
        if not set(required)<=cols:
            if allow_skip:missing+=1;continue
            raise RuntimeError("required native fields absent: "+str(sorted(set(required)-cols))+" in "+path)
        parts.append("SELECT "+",".join((f"CAST({f} AS VARCHAR)" if f in cols else "NULL::VARCHAR")+" AS "+f for f in fields)+" FROM "+rq([path]))
    return " UNION ALL ".join(parts),missing

def native_month(c,temp,uf,m,inv):
    pa=inv.get(("PA",uf,m),[])
    am=inv.get(("AM",uf,m),[])
    if not pa or not am:raise RuntimeError("missing PA/AM "+uf+"/"+ym(m))
    all_ap=[(sub,inv[(sub,uf,m)]) for sub in sorted(APACS) if (sub,uf,m) in inv]
    inputs=pa+[f for _,files in all_ap for f in files]
    check_files(inputs)
    scratch=temp/"native_tmp";scratch.mkdir()
    try:
        sql,_=native_union(c,pa,PA_FIELDS,PA_REQUIRED)
        c.execute(f"""CREATE TEMP VIEW native_pa AS SELECT
          upper(trim(pa_docorig)) pa_docorig,trim(pa_autoriz) pa_autoriz,trim(pa_cmp) pa_cmp,
          CASE WHEN regexp_full_match(trim(pa_proc_id),'[0-9]{{1,10}}') THEN lpad(trim(pa_proc_id),10,'0') END pa_proc_id,
          {','.join(PA_FIELDS[len(PA_REQUIRED):])} FROM ({sql})""")
        total=export(c,scratch/"eventos_pa.parquet","SELECT * FROM native_pa WHERE left(pa_proc_id,2)='06'")
        c.execute(f"""CREATE TEMP TABLE p0 AS SELECT pa_docorig doc,pa_autoriz auth,pa_cmp cmp,count(*)::BIGINT n
           FROM {rq([scratch/'eventos_pa.parquet'])} GROUP BY ALL""")
        elig=f"doc IN ('P','S') AND {valid_auth('auth')} AND {month('cmp')} IS NOT NULL"
        c.execute(f"CREATE TEMP TABLE k0 AS SELECT DISTINCT auth,cmp FROM p0 WHERE {elig}")
        c.execute("CREATE TEMP TABLE a0(auth VARCHAR,cmp VARCHAR,raw VARCHAR,sub VARCHAR)")
        rejected=0
        for sub,files in all_ap:
            src,skip=native_union(c,files,AP_REQUIRED,AP_REQUIRED,allow_skip=(sub!="AM"))
            rejected+=skip
            if not src:continue
            c.execute(f"""INSERT INTO a0 SELECT DISTINCT auth,cmp,
                CASE WHEN raw='' OR regexp_full_match(raw,'0+') THEN NULL ELSE raw END,{lit(sub)}
              FROM (SELECT trim(ap_autoriz) auth,trim(ap_cmp) cmp,trim(ap_cnspcn) raw FROM ({src}))
              WHERE auth IN (SELECT auth FROM k0)""")
        # The exact primary AM value must agree with every observed nonempty
        # raw value on that authorization in the same file month.
        valid=f"regexp_full_match(raw_min,{lit(RAW_PATTERN)}) AND length(replace(raw_min,left(raw_min,1),''))>0 AND left(raw_min,2)<>'99'"
        c.execute(f"""CREATE TEMP TABLE x0 AS
          WITH mm AS (SELECT k.auth,k.cmp,count(a.auth) matched,
             min(a.raw) raw_min,max(a.raw) raw_max,
             count(a.auth) FILTER(WHERE a.sub='AM' AND a.cmp=k.cmp) am_matched,
             count(a.raw) FILTER(WHERE a.sub='AM' AND a.cmp=k.cmp) exact_n
             FROM k0 k LEFT JOIN a0 a ON a.auth=k.auth GROUP BY k.auth,k.cmp)
          SELECT *,coalesce(({valid}),false) raw_ok FROM mm""")
        export(c,scratch/"referencias.parquet",f"""
          SELECT p.doc pa_docorig,p.auth pa_autoriz,p.cmp pa_cmp,p.n n_pa,
           CASE WHEN {valid_auth('p.auth')} AND p.doc IN ('P','S') AND {month('p.cmp')} IS NOT NULL
                 AND x.raw_min=x.raw_max THEN sha256('sia:ap_cnspcn:raw:v1:'||x.raw_min) END ref_fonte,
           CASE WHEN x.raw_min IS NULL OR x.raw_min<>x.raw_max THEN 'NAO_APLICAVEL'
                WHEN x.raw_ok AND contains(x.raw_min,chr(127)) THEN 'CARACTERE_PROBLEMATICO'
                WHEN x.raw_ok THEN 'TEXTO15_TRADUZIVEL' ELSE 'FORMATO_EM_REVISAO' END formato,
           CASE WHEN x.exact_n>0 AND x.raw_min=x.raw_max THEN 'EXATO_CMP' ELSE 'NAO_APLICAVEL' END temporal,
           CASE WHEN x.exact_n>0 THEN 'PRIMARIA' ELSE 'NAO_APLICAVEL' END familia,
           CASE WHEN coalesce(p.doc,'') NOT IN ('P','S') THEN 'NAO_APAC'
                WHEN NOT {valid_auth('p.auth')} THEN 'AUTORIZ_INVALIDA'
                WHEN {month('p.cmp')} IS NULL THEN 'COMP_PA_INVALIDA'
                WHEN coalesce(x.matched,0)=0 THEN 'SEM_APAC_OBSERVADA'
                WHEN x.raw_min<>x.raw_max THEN 'CONFLITO_CNSPCN'
                WHEN x.raw_min IS NULL THEN 'APAC_SEM_CNSPCN'
                WHEN x.raw_ok AND x.exact_n>0 THEN 'CANDIDATO_EXATO'
                ELSE 'FORMATO_OU_CMP_EM_REVISAO' END situacao
          FROM p0 p LEFT JOIN x0 x ON p.auth=x.auth AND p.cmp=x.cmp
        """)
        status={k:int(v) for k,v in c.execute("SELECT situacao,sum(n_pa) FROM "+rq([scratch/"referencias.parquet"])+" GROUP BY situacao").fetchall()}
        if sum(status.values())!=total:raise RuntimeError("native reference reconciliation")
        src,_=native_union(c,am,AM_FIELDS,AP_REQUIRED)
        export(c,scratch/"eventos_apac.parquet",f"""SELECT trim(ap_autoriz) ap_autoriz,
             am_peso,am_altura,ap_dtinic,ap_dtfim FROM ({src}) q
             WHERE EXISTS (SELECT 1 FROM k0 WHERE auth=trim(q.ap_autoriz) AND cmp=trim(q.ap_cmp))""")
        b={"uf":uf,"competencia":ym(m),"registros":total,"situacoes":status,
           "per_row_alphabet":True,"exact_local":rejected==0}
        result=monthly(c,temp,b,scratch)
        result["exact_local"]=result.pop("full_window")
        result["pa_files"]=len(pa);result["am_files"]=len(am)
        result["apac_files_skipped"]=rejected
        for key in ("SEM_APAC_OBSERVADA","APAC_SEM_CNSPCN","CONFLITO_CNSPCN","FORMATO_OU_CMP_EM_REVISAO","NAO_APAC","AUTORIZ_INVALIDA","COMP_PA_INVALIDA"):
            result[key]=status.get(key,0)
        check_files(inputs)
        return result
    finally:
        shutil.rmtree(scratch)

def fold_specs():
    result={}
    for u in UFS:
        # FIT and rejector use disjoint target people; calibration and test
        # select other target people. Full historical dictionary supplies distractors.
        dates={
          "FIT_A":(202012,202101,202106,0,40),
          "FIT_B":(202112,202201,202206,0,40),
          "GATE":(202306,202307,202312,40,60),
          "GATE_GAP":(202206,202307,202312,40,60),
          "CAL":(202306,202307,202312,60,80),
          "CAL_GAP":(202206,202307,202312,60,80),
        }
        if u=="GO":
            dates.update(TEST=(202312,202401,202410,80,100),
                TEST_GAP=(202212,202401,202410,80,100),
                LATE=(202410,202411,202608,80,100),
                REAL=(202410,202411,202608,0,100))
        else:
            dates.update(TEST=(202412,202501,202508,80,100),
                TEST_GAP=(202312,202501,202508,80,100),
                LATE=(202508,202509,202608,80,100),
                REAL=(202508,202509,202608,0,100))
        for z,(cut,start,end,lo,hi) in dates.items():
            cm=mi(cut)
            result[z+"_"+u]={"uf":u,"split":z,"anchor":f"A_{ym(cm-ANCHOR_MONTHS+1)}_{cut}",
                "target":f"T_{start}_{end}","cut":cut,"start":start,"end":end,
                "fold_lo":lo,"fold_hi":hi}
    return result

def period_months(period):
    role,lo,hi=period.split("_")
    return role,mi(lo),mi(hi)

def timeline_task(c,temp,paths,shard):
    n=export(c,temp/"first.parquet",f"""SELECT auth,min(m)::INTEGER first_month
       FROM {rq(paths)} WHERE hash(auth)%{EP_SHARDS}={shard} GROUP BY auth""")
    return {"authorizations":n}


def candidate_v2(c,temp,a,spec,anchor_paths,target_paths,anchor_audit,target_audit,prior_paths=None):
    uf=spec["uf"];z=spec["split"];real=z=="REAL"
    c.execute("CREATE TEMP VIEW ea AS SELECT * FROM "+rq(anchor_paths))
    c.execute("CREATE TEMP VIEW et AS SELECT * FROM "+rq(target_paths))
    c.execute("CREATE TEMP VIEW ga AS SELECT * FROM "+rq(anchor_audit))
    c.execute("CREATE TEMP VIEW gt AS SELECT * FROM "+rq(target_audit))
    split=f"hash('split_med_v2:'||e.ref)%100 BETWEEN {spec['fold_lo']} AND {spec['fold_hi']-1}"
    mask="TRUE" if real else f"NOT (({split}) AND hash('open_med_v2:'||e.ref)%5=0)"
    c.execute("""CREATE TEMP TABLE base_anc AS SELECT e.* FROM ea e JOIN ga g USING(ref) WHERE g.ok""")
    c.execute("CREATE TEMP TABLE historical_refs AS SELECT DISTINCT ref FROM base_anc")
    c.execute(f"CREATE TEMP TABLE anc AS SELECT e.* FROM base_anc e WHERE {mask}")
    c.execute("CREATE TEMP TABLE known_refs AS SELECT DISTINCT ref FROM anc")
    if real:
        if not prior_paths:raise RuntimeError("V1 missing-reference screen required")
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT e.*,false AS known,'REAL' AS unknown_reason
          FROM et e JOIN (SELECT DISTINCT eid FROM {rq(prior_paths)} WHERE estado='SEM_REFERENCIA') v USING(eid)
          WHERE e.estado='SEM_REFERENCIA'
          ORDER BY hash('real_med_v2:'||eid),eid LIMIT {a.real_cap}""")
    else:
        c.execute(f"""CREATE TEMP TABLE tar AS SELECT e.*,p.ref IS NOT NULL AS known,
          CASE WHEN p.ref IS NOT NULL THEN 'KNOWN' WHEN h.ref IS NOT NULL THEN 'MASKED' ELSE 'NATURAL' END unknown_reason
          FROM et e JOIN gt g USING(ref)
          LEFT JOIN known_refs p USING(ref) LEFT JOIN historical_refs h USING(ref)
          WHERE g.ok AND {split}
          ORDER BY hash('target_med_v2:'||e.eid),e.eid LIMIT {a.episode_cap}""")
    # Build keys from anchor episodes (not future target data) then cap key frequency.
    c.execute('CREATE TEMP TABLE tk AS '+keys_sql('tar','eid',True))
    c.execute('CREATE TEMP TABLE ak AS '+keys_sql('anc','ref',False,restrict=True))
    c.execute(f'CREATE TEMP TABLE kfreq AS SELECT chave,count(*)::BIGINT nf FROM ak GROUP BY chave HAVING count(*)<={a.max_freq}')
    c.execute(f"""CREATE TEMP TABLE ranks AS WITH m AS (SELECT t.id eid,k.id ref,count(DISTINCT t.rota)::INTEGER routes,
      count(DISTINCT t.chave)::INTEGER nkeys,min(f.nf)::BIGINT rarity FROM tk t JOIN kfreq f USING(chave) JOIN ak k USING(chave) GROUP BY 1,2)
      SELECT *,count(*) OVER(PARTITION BY eid) ncand,row_number() OVER(PARTITION BY eid ORDER BY routes DESC,nkeys DESC,rarity,ref) rn FROM m""")
    c.execute(f"""CREATE TEMP TABLE prof AS WITH seq AS (
      SELECT *,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m
      FROM anc WHERE ref IN (SELECT ref FROM ranks WHERE rn<={a.max_candidates}))
      SELECT ref,count(*)::BIGINT ne,sum(n)::BIGINT n,max(m1) m1,sum(n_am)::BIGINT n_am,
      avg(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_avg,
      stddev_pop(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_sd,
      avg(regimen_changes::DOUBLE/greatest(nm,1)) change_avg,
      min(amin) amin,max(amax) amax,min(age_first) age_first,max(age_last) age_last,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,
      {','.join(list_union(x)+' AS '+x for x in LISTS)},
      last(last_mun ORDER BY m1,eid) FILTER(WHERE last_mun IS NOT NULL) last_mun,
      last(last_cnes ORDER BY m1,eid) FILTER(WHERE last_cnes IS NOT NULL) last_cnes,
      last(last_reg ORDER BY m1,eid) FILTER(WHERE last_reg IS NOT NULL) last_reg,
      last(last_dose ORDER BY m1,eid) FILTER(WHERE last_dose IS NOT NULL) last_dose,
      avg(qty) qty,median(peso) peso,median(altura) altura FROM seq GROUP BY ref""")
    c.execute(f"""CREATE TEMP TABLE flow AS WITH x AS (SELECT ref,first_mun mun,first_cnes dst,lag(last_cnes) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT mun,src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE mun IS NOT NULL AND src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2,3)
       SELECT *,sum(n) OVER(PARTITION BY mun,src) total FROM v""")
    c.execute("""CREATE TEMP TABLE therapy AS WITH x AS (SELECT ref,first_reg dst,lag(last_reg) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2)
       SELECT *,sum(n) OVER(PARTITION BY src) total FROM v""")
    export(c,temp/'targets.parquet',f"""SELECT t.eid,t.ref AS truth,t.known,t.ref_modo,t.n,t.unknown_reason,
      count(r.ref)::BIGINT ncand,coalesce(bool_or(r.ref=t.ref),false) in_block,
      coalesce(bool_or(r.ref=t.ref AND r.rn<={a.max_candidates}),false) retained
      FROM tar t LEFT JOIN ranks r USING(eid) GROUP BY t.eid,t.ref,t.known,t.ref_modo,t.n,t.unknown_reason""")
    n=export(c,temp/'pairs.parquet',f"""SELECT r.eid,r.ref,(r.ref=t.ref)::INTEGER y,{pair_features()}
      FROM ranks r JOIN tar t USING(eid) JOIN prof p ON r.ref=p.ref
      LEFT JOIN flow fl ON fl.mun=t.first_mun AND fl.src=p.last_cnes AND fl.dst=t.first_cnes
      LEFT JOIN therapy th ON th.src=p.last_reg AND th.dst=t.first_reg
      WHERE r.rn<={a.max_candidates}""")
    cov=rows(c,'SELECT known,count(*) episodios,sum(n)::BIGINT registros,count(*) FILTER(WHERE in_block) in_block,count(*) FILTER(WHERE retained) retained,count(*) FILTER(WHERE ncand>0) com_cand,count(*) FILTER(WHERE ncand>'+str(a.max_candidates)+') truncados FROM '+rq([temp/'targets.parquet'])+' GROUP BY known ORDER BY known')
    counts=rows(c,'SELECT y,count(*) pares FROM '+rq([temp/'pairs.parquet'])+' GROUP BY y ORDER BY y')
    return {'uf':uf,'split':z,'pares':n,'cobertura':cov,'classes':counts,'ancoras':c.execute('SELECT count(*) FROM known_refs').fetchall()[0][0]}


def local_model(c,temp,a,uf):
    import numpy as np, joblib, sklearn
    from sklearn.ensemble import HistGradientBoostingClassifier
    p=[a.private/f'pairs_{z}_{uf}'/'pairs.parquet' for z in ('FIT_A','FIT_B')]
    sql=','.join(FEATURES)
    frames=[];counts={}
    for y,cap in ((1,300000),(0,1500000)):
        d=c.execute(f"SELECT {sql},y FROM {rq(p)} WHERE y={y} ORDER BY hash(eid||ref) LIMIT {cap}").fetchdf()
        frames.append(d);counts[str(y)]=len(d)
    if min(counts.values())<100:
        return {'fit':False,'classes':counts,'reason':'insufficient labeled pairs'}
    import pandas as pd
    df=pd.concat(frames,ignore_index=True);del frames
    x=df[FEATURES].to_numpy(dtype=np.float32);y=df.y.to_numpy(dtype=np.int8);del df
    w=np.where(y==1,1.0, max(0.05,min(1.0,counts['1']*3/max(counts['0'],1))))
    model=HistGradientBoostingClassifier(max_iter=180,learning_rate=.08,max_leaf_nodes=31,min_samples_leaf=60,l2_regularization=1.,random_state=7319,early_stopping=False)
    model.fit(x,y,sample_weight=w)
    joblib.dump({'version':VERSION,'features':FEATURES,'model':model},temp/'model.joblib',compress=3)
    return {'fit':True,'classes':counts,'features':FEATURES,'sklearn':sklearn.__version__}

def score_v2(c,temp,a,z,uf,use_gate=False):
    import numpy as np, pandas as pd, joblib
    src=a.private/f'pairs_{z}_{uf}'
    tar=c.execute('SELECT * FROM '+rq([src/'targets.parquet'])).fetchdf()
    df=c.execute('SELECT * FROM '+rq([src/'pairs.parquet'])).fetchdf()
    df.attrs['max_candidates']=a.max_candidates
    tar['rule_ref']=None;tar['best_ref']=None;tar['score']=np.nan;tar['margin']=np.nan;tar['gate_score']=np.nan
    for name in FEATURES:tar['top_'+name]=np.nan
    if len(df):
        rr=df.loc[rule_mask(df),['eid','ref']].copy()
        if len(rr):
            rr=rr.loc[~rr.eid.duplicated(keep=False)].set_index('eid')['ref']
            tar['rule_ref']=tar.eid.map(rr)
        model_path=a.private/f'model_{uf}'/'model.joblib'
        if model_path.exists():
            model=joblib.load(model_path)['model']
            arr=np.empty(len(df),dtype=np.float32)
            for start in range(0,len(df),100000):
                sl=slice(start,start+100000)
                arr[sl]=model.predict_proba(df.iloc[sl][FEATURES].to_numpy(dtype=np.float32))[:,1]
            df['score']=arr
            df=df.sort_values(['eid','score','ref'],ascending=[True,False,True],kind='mergesort')
            top=df.drop_duplicates('eid',keep='first').set_index('eid')
            second=df.loc[df.groupby('eid',sort=False).cumcount()==1].set_index('eid')['score']
            tar['best_ref']=tar.eid.map(top.ref);tar['score']=tar.eid.map(top.score)
            tar['margin']=tar['score']-tar.eid.map(second).fillna(0.0)
            for name in FEATURES:tar['top_'+name]=tar.eid.map(top[name])
    gp=a.private/f'gate_{uf}'/'gate.joblib'
    if use_gate and gp.exists():
        valid=tar.best_ref.notna();gate_model=joblib.load(gp)['model']
        if valid.any():tar.loc[valid,'gate_score']=gate_model.predict_proba(gate_matrix(tar.loc[valid]))[:,1]
    tar['uf']=uf;tar['split']=z
    c.register('scores_df',tar)
    export(c,temp/'scores.parquet','SELECT * FROM scores_df')
    return {'uf':uf,'split':z,'episodios':len(tar),'com_regra':int(tar.rule_ref.notna().sum()),'pontuados':int(tar.best_ref.notna().sum())}


GATE_FEATURES=["score","margin","ncand"]+["top_"+n for n in FEATURES]

def gate_matrix(df):
    import numpy as np
    return df[GATE_FEATURES].fillna(-1.0).to_numpy(dtype=np.float32)

def rejector_model(c,temp,a,uf):
    import joblib
    from sklearn.ensemble import HistGradientBoostingClassifier
    paths=[a.private/f"rank_{z}_{uf}"/"scores.parquet" for z in ("GATE","GATE_GAP")]
    d=c.execute("SELECT * FROM "+rq(paths)).fetchdf()
    d=d.loc[d.best_ref.notna() & (d.ncand<=a.max_candidates)].copy()
    y=(d.known.astype(bool)&d.best_ref.eq(d.truth)).fillna(False).astype("int8").to_numpy()
    counts={"positive":int(y.sum()),"negative":int(len(y)-y.sum())}
    if min(counts.values())<100:return {"fit":False,"classes":counts}
    model=HistGradientBoostingClassifier(max_iter=120,learning_rate=.05,max_leaf_nodes=15,min_samples_leaf=60,l2_regularization=2.,early_stopping=False,random_state=8327)
    model.fit(gate_matrix(d),y)
    joblib.dump({"model":model,"features":GATE_FEATURES},temp/"gate.joblib",compress=3)
    return {"fit":True,"classes":counts,"features":GATE_FEATURES}

def accept_v2(df,method,thr,margin,cap):
    if method=="REGRA":return acceptance(df,"REGRA",0,0,cap)
    col="gate_score" if method=="ML_GATE" else "score"
    return (df.best_ref.notna()&(df.ncand<=cap)&(df[col]>=thr)&(df.margin>=margin))

def evaluate_v2(df,a,method,thr,margin):
    mask=accept_v2(df,method,thr,margin,a.max_candidates)
    col="rule_ref" if method=="REGRA" else "best_ref"
    result=metrics(df,mask,col)
    result["gate"]=bool(gate(result,a) and result["precisao"] is not None and result["precisao"]>=a.target_precision)
    return result

def calibrate_v2(c,temp,a):
    grids=[];thresholds=[];tests=[];unknown=[];proposals=[]
    for uf in UFS:
        dfs={z:c.execute("SELECT * FROM "+rq([a.private/f"score_{z}_{uf}"/"scores.parquet"])).fetchdf()
             for z in ("CAL","CAL_GAP","TEST","TEST_GAP","LATE","REAL")}
        picks=[]
        for method in ("REGRA","ML_RANK","ML_GATE"):
            grid=[(0.,0.)] if method=="REGRA" else [(t,m) for t in (.80,.90,.95,.97,.98,.99,.995,.997,.999,.9995,.9999) for m in (.02,.05,.10,.15,.25,.40)]
            trials=[]
            for t,m in grid:
                v=evaluate_v2(dfs["CAL"],a,method,t,m);g=evaluate_v2(dfs["CAL_GAP"],a,method,t,m)
                ok=v["gate"] and g["gate"]
                rec={"uf":uf,"metodo":method,"score_min":t,"margem_min":m,"aprovado_cal_ambos":ok,
                     "cal_corretos":v["corretos"],"gap_corretos":g["corretos"],
                     **{"cal_"+k:x for k,x in v.items() if k!="corretos"},
                     **{"gap_"+k:x for k,x in g.items() if k!="corretos"}}
                grids.append(rec);trials.append(rec)
            good=[r for r in trials if r["aprovado_cal_ambos"]]
            pick=max(good or trials,key=lambda r:(r["cal_corretos"]+r["gap_corretos"] if good else min(r["cal_ic95_grupo_inf"],r["gap_ic95_grupo_inf"]),r["cal_corretos"],r["score_min"],r["margem_min"]))
            picks.append(pick)
        approved=[r for r in picks if r["aprovado_cal_ambos"]]
        winner=max(approved,key=lambda r:(r["cal_corretos"]+r["gap_corretos"],r["cal_ic95_grupo_inf"],r["score_min"])) if approved else None
        # The winner is fixed on CAL; TEST and LATE cannot switch it.
        for pick in picks:
            method=pick["metodo"];t=pick["score_min"];m=pick["margem_min"]
            selected=winner is pick
            ev={z:evaluate_v2(dfs[z],a,method,t,m) for z in ("TEST","TEST_GAP","LATE")}
            historical=bool(selected and ev["TEST"]["gate"] and ev["TEST_GAP"]["gate"])
            recent=bool(historical and ev["LATE"]["gate"])
            thresholds.append({"uf":uf,"metodo":method,"score_min":t,"margem_min":m,
                "selecionado_cal":selected,"aprovado_cal_ambos":pick["aprovado_cal_ambos"],
                "aprovado_historico":historical,"aprovado_recente":recent})
            for z,v in ev.items():
                tests.append({"uf":uf,"metodo":method,"split":z,"selecionado_cal":selected,
                    "score_min":t,"margem_min":m,**v})
                d=dfs[z];mask=accept_v2(d,method,t,m,a.max_candidates)
                for reason,sub in d.groupby("unknown_reason"):
                    col="rule_ref" if method=="REGRA" else "best_ref"
                    unknown.append({"uf":uf,"metodo":method,"split":z,"tipo":str(reason),
                        **metrics(sub,mask.loc[sub.index],col)})
            real=dfs["REAL"];rm=accept_v2(real,method,t,m,a.max_candidates)
            proposals.append({"uf":uf,"metodo":method,"selecionado_cal":selected,
                "aprovado_historico":historical,"aprovado_recente":recent,
                "episodios_amostrados":len(real),"registros_amostrados":int(real.n.sum()),
                "candidatos_hipoteticos":int(rm.sum()),"registros_candidatos":int(real.loc[rm,"n"].sum()),
                "atribuidos":0})
        if winner is None:log("SEM METODO APROVADO NA CALIBRACAO "+uf)
    return {"grade_calibracao":grids,"limiares":thresholds,"teste_final":tests,"teste_por_tipo":unknown,
            "propostas_reais":proposals,"aplicados":0}

def selftest_v2(a):
    # Existing integration test + native, exact-only evidence on a tiny fixture.
    selftest(a)
    import pandas as pd
    from types import SimpleNamespace
    with tempfile.TemporaryDirectory(prefix="med_v2_test_") as folder:
        root=Path(folder);spill=root/"spill";spill.mkdir()
        inv=defaultdict(list);monthly_paths=[]
        for comp,auth in (("202001","1"),("202002","2")):
            m=mi(comp);d=root/comp;d.mkdir();out=d/"out";out.mkdir()
            with conn(a,spill) as c:
                pa=pd.DataFrame({"pa_proc_id":["0601010001"]*3,"pa_docorig":["P","S","C"],
                    "pa_autoriz":[auth,auth,"0"],"pa_cmp":[comp]*3,"pa_idade":["40"]*3,
                    "pa_sexo":["F"]*3,"pa_cidpri":["M059"]*3,"pa_cidsec":["I10"]*3,
                    "pa_munpcn":["123456"]*3,"pa_coduni":["1234567"]*3,"pa_racacor":["01"]*3,
                    "pa_gestao":["123456"]*3,"pa_qtdapr":["30"]*3})
                ap=pd.DataFrame({"ap_autoriz":[auth],"ap_cmp":[comp],"ap_cnspcn":["1â345678901234"+chr(127)],
                   "am_peso":["65"],"am_altura":["165"],"ap_dtinic":["20200101"],"ap_dtfim":["20200228"]})
                for sub,df in (("PA",pa),("AM",ap)):
                    f=d/(sub+".parquet")
                    c.register("fixture",df);export(c,f,"SELECT * FROM fixture");c.unregister("fixture")
                    inv[(sub,"GO",m)].append((str(f),*file_stat(f)))
                v=native_month(c,out,"GO",m,inv)
                assert v["registros_pa"]==3 and v["elegiveis"]==2 and v["candidatos_exatos"]==2
                monthly_paths.append(out/"mensal.parquet")
        with conn(a,spill) as c:
            t=root/"timeline";t.mkdir();timeline_task(c,t,monthly_paths,0)
        # The target and anchor are independently aggregated from their own dates.
        ep=[];au=[]
        for i,p in enumerate(monthly_paths):
            d=root/f"ep{i}";d.mkdir()
            with conn(a,spill) as c:episodes(c,d,"GO",[p])
            ep.append(d/"episodios.parquet")
            d=root/f"au{i}";d.mkdir()
            with conn(a,spill) as c:audit(c,d,[ep[-1]])
            au.append(d/"auditoria.parquet")
        with conn(a,spill) as c:
            d=root/"pairs";d.mkdir()
            spec={"uf":"GO","split":"TEST","fold_lo":0,"fold_hi":100}
            v=candidate_v2(c,d,SimpleNamespace(episode_cap=100,real_cap=100,max_freq=128,max_candidates=96),
                spec,[ep[0]],[ep[1]],[au[0]],[au[1]])
            assert sum(x["episodios"] for x in v["cobertura"])==1
    log("SELFTEST_OK_V2: native exact AM, DEL, PA accounting and causal anchor/target")

def main():
    import duckdb,numpy,pandas,sklearn,joblib
    p=argparse.ArgumentParser(description="MED_TRAJ V2 GO/SP: historical exact evidence, local models and causal validation")
    p.add_argument("--lake-root",default="/dados/abertos/suslabx")
    p.add_argument("--input-root",default="/dados/abertos/suslabx/staging/psql_snapshot/sia/200801_")
    p.add_argument("--prior-run",default="med_traj_20261211")
    p.add_argument("--run-id",default="med_traj_v2_go_sp_20261213")
    p.add_argument("--workers",type=int,default=2)
    p.add_argument("--memory",default="8GB")
    p.add_argument("--fallback-memory",default="16GB")
    p.add_argument("--episode-cap",type=int,default=30000)
    p.add_argument("--real-cap",type=int,default=40000)
    p.add_argument("--max-freq",type=int,default=128)
    p.add_argument("--max-candidates",type=int,default=96)
    p.add_argument("--target-precision",type=float,default=.99)
    p.add_argument("--max-unknown",type=float,default=.01)
    p.add_argument("--min-groups",type=int,default=400)
    p.add_argument("--plan-only",action="store_true")
    p.add_argument("--self-test",action="store_true")
    a=p.parse_args();os.umask(0o077)
    if (not all(re.fullmatch(r"[1-9][0-9]*(GB|MB)",x) for x in (a.memory,a.fallback_memory))
        or not 1<=a.workers<=2 or not 1<=a.max_candidates<=128 or not 1<=a.max_freq<=256
        or not 1<=a.episode_cap<=100000 or not 1<=a.real_cap<=100000
        or not .99<=a.target_precision<1 or not 0<a.max_unknown<=.01 or a.min_groups<400):
        p.error("limits invalid or weaker than V1")
    if a.self_test:selftest_v2(a);return
    if not all(re.fullmatch("[a-zA-Z0-9_-]+",x) for x in (a.run_id,a.prior_run)) or a.run_id==a.prior_run:p.error("invalid run-id")
    lake=Path(a.lake_root).resolve(strict=True);root=Path(a.input_root).resolve(strict=True)
    if root.name!="200801_" or not (root.is_relative_to(lake/"staging"/"psql_snapshot") or root.is_relative_to(lake/"bronze")):
        p.error("native immutable SIA series required")
    a.run=lake/"state"/"identity"/a.run_id;a.run.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.run,0o700)
    a.private=a.run/"private";a.private.mkdir(exist_ok=True,mode=0o700)
    a.report=a.run/"reports";a.report.mkdir(exist_ok=True,mode=0o700)
    lo,hi=mi(201801),mi(202608)
    specs=fold_specs();periods=sorted({v[k] for v in specs.values() for k in ("anchor","target")})
    with (a.run/".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        inv=native_inventory(root,lo,hi)
        plan=[{"uf":u,"competencia":ym(m),"pa_files":len(inv.get(("PA",u,m),[])),
               "am_files":len(inv.get(("AM",u,m),[])),
               "apac_files":sum(len(inv.get((sub,u,m),[])) for sub in APACS)}
              for u in UFS for m in range(lo,hi+1)]
        save_tsv(a.report/"inventario.tsv",plan)
        missing=[x for x in plan if not x["pa_files"] or not x["am_files"]]
        atomic(a.report/"preflight.json",{"planned":len(plan),"missing":missing,"source_scope":"LOCAL_UNVERIFIED","folds":specs})
        log(f"PLAN PA/AM {len(plan)-len(missing)}/{len(plan)} observed; periods={len(periods)} missing={len(missing)}")
        if missing:
            raise RuntimeError("Missing native PA/AM months; see reports/inventario.tsv; no silent period reduction")
        prior=lake/"state"/"identity"/a.prior_run
        fq=readj(prior/"reports"/"final.json")
        if fq.get("status")!="FINALIZADO" or fq.get("aplicados")!=0:raise RuntimeError("completed V1 required for REAL screen")
        prior_paths={u:[prior/"private"/f"ep_{u}_{b:02d}"/"episodios.parquet" for b in range(EP_SHARDS)] for u in UFS}
        prior_stats=[(str(f),*file_stat(f)) for files in prior_paths.values() for f in files]
        if a.plan_only:return
        selftest_v2(a)
        inputs=[(sub,u,ym(m),str(Path(path).relative_to(root)),size,mt)
             for (sub,u,m),files in sorted(inv.items()) for path,size,mt in files]
        cfg={"version":VERSION,"code_sha256":sha(Path(__file__)),"root":str(root),"inputs":inputs,
             "prior_run":a.prior_run,"prior_final_sha256":sha(prior/"reports"/"final.json"),"prior_inputs":prior_stats,
             "duckdb":duckdb.__version__,"numpy":numpy.__version__,"pandas":pandas.__version__,
             "sklearn":sklearn.__version__,"joblib":joblib.__version__,
             "episode_cap":a.episode_cap,"real_cap":a.real_cap,"max_freq":a.max_freq,"max_candidates":a.max_candidates,
             "target_precision":a.target_precision,"max_unknown":a.max_unknown,"min_groups":a.min_groups,
             "folds":specs,"features":FEATURES,"gate_features":GATE_FEATURES,"episode_shards":EP_SHARDS,"audit_shards":AUDIT_SHARDS}
        a.digest=hashlib.sha256(json.dumps(cfg,sort_keys=True).encode()).hexdigest()
        manifest=a.run/"manifest.json"
        if manifest.exists() and readj(manifest)["digest"]!=a.digest:raise RuntimeError("configuration changed; new run-id required")
        atomic(manifest,{"digest":a.digest,"config":cfg})
        log(f"RUN={a.run_id}; no production writes; native local scope; {len(plan)} monthly blocks")
        mkeys=[u+"_"+ym(m) for u in UFS for m in range(lo,hi+1)]
        def mm(k):
            u,m=k.split("_")
            return commit_task(a,"mes_"+k,lambda c,t:native_month(c,t,u,mi(m),inv))
        mres=phase(a,"mensal",mkeys,mm)
        save_tsv(a.report/"mensal.tsv",[mres[k] for k in sorted(mres)])
        def mpaths(u,l,h):
            return [a.private/f"mes_{u}_{ym(m)}"/"mensal.parquet" for m in range(l,h+1)]
        tkeys=[f"{u}_{j:02d}" for u in UFS for j in range(EP_SHARDS)]
        def timeline(k):
            u,j=k.split("_")
            return commit_task(a,"timeline_"+k,lambda c,t:timeline_task(c,t,mpaths(u,lo,hi),int(j)))
        phase(a,"timeline",tkeys,timeline)
        ekeys=[f"{period}_{u}_{j:02d}" for period in periods for u in UFS for j in range(EP_SHARDS)]
        def ep(k):
            period,u,j=k.rsplit("_",2);role,l,h=period_months(period)
            first=a.private/f"timeline_{u}_{j}"/"first.parquet" if role=="T" else None
            return commit_task(a,"ep_"+k,lambda c,t:episodes(c,t,u,mpaths(u,l,h),int(j),first,l))
        eres=phase(a,"episodios",ekeys,ep)
        esum=defaultdict(lambda:{"episodios":0,"registros":0,"meses":0})
        for key,value in eres.items():
            period,u,_=key.rsplit("_",2)
            for row in value["contagem"]:
                d=esum[(period,u,row["estado"])]
                for k in d:d[k]+=row[k]
        save_tsv(a.report/"episodios.tsv",[{"periodo":p,"uf":u,"estado":s,**d} for (p,u,s),d in sorted(esum.items())])
        def epaths(period,u):
            return [a.private/f"ep_{period}_{u}_{j:02d}"/"episodios.parquet" for j in range(EP_SHARDS)]
        akeys=[f"{period}_{j:02d}" for period in periods for j in range(AUDIT_SHARDS)]
        def au(k):
            period,j=k.rsplit("_",1)
            return commit_task(a,"audit_"+k,lambda c,t:audit(c,t,[f for u in UFS for f in epaths(period,u)],int(j)))
        ar=phase(a,"audit",akeys,au)
        asum=defaultdict(lambda:{"tokens":0,"episodios":0,"registros":0,"multi_uf":0,"com_estrita":0,"com_del":0})
        for key,value in ar.items():
            period,_=key.rsplit("_",1)
            for row in value["tokens"]:
                d=asum[(period,row["estado"])]
                for k in d:d[k]+=row[k]
        save_tsv(a.report/"auditoria.tsv",[{"periodo":p,"estado":s,**d} for (p,s),d in sorted(asum.items())])
        def apaths(period):
            return [a.private/f"audit_{period}_{j:02d}"/"auditoria.parquet" for j in range(AUDIT_SHARDS)]
        keys=list(specs)
        def pp(k):
            spec=specs[k];u=spec["uf"];ap=spec["anchor"];tp=spec["target"]
            if spec["split"]=="REAL":check_files(prior_stats)
            return commit_task(a,"pairs_"+k,lambda c,t:candidate_v2(c,t,a,spec,epaths(ap,u),epaths(tp,u),apaths(ap),apaths(tp),prior_paths[u]))
        pres=phase(a,"pares",keys,pp)
        save_tsv(a.report/"cobertura.tsv",[dict(uf=v["uf"],split=v["split"],**r) for v in pres.values() for r in v["cobertura"]])
        models=phase(a,"model",list(UFS),lambda u:commit_task(a,"model_"+u,lambda c,t:local_model(c,t,a,u)),workers=1)
        rankkeys=[z+"_"+u for z in ("GATE","GATE_GAP") for u in UFS]
        def rank(k):
            z,u=k.rsplit("_",1)
            return commit_task(a,"rank_"+k,lambda c,t:score_v2(c,t,a,z,u,False))
        phase(a,"rank_gate",rankkeys,rank,workers=1)
        gates=phase(a,"gate",list(UFS),lambda u:commit_task(a,"gate_"+u,lambda c,t:rejector_model(c,t,a,u)),workers=1)
        atomic(a.report/"modelo.json",{"rank":models,"gate":gates})
        skeys=[z+"_"+u for z in ("CAL","CAL_GAP","TEST","TEST_GAP","LATE","REAL") for u in UFS]
        def sc(k):
            z,u=k.rsplit("_",1)
            return commit_task(a,"score_"+k,lambda c,t:score_v2(c,t,a,z,u,True))
        phase(a,"scores",skeys,sc,workers=1)
        result=commit_task(a,"calibracao",lambda c,t:calibrate_v2(c,t,a))
        for k,v in result.items():
            if isinstance(v,list):save_tsv(a.report/(k+".tsv"),v)
        final={"run_id":a.run_id,"status":"FINALIZADO","aplicados":0,"blocos_mensais":len(mres),
           "periodos":len(periods),"pares":sum(v["pares"] for v in pres.values()),
           "aprovados_historicos":sum(r["aprovado_historico"] for r in result["limiares"]),
           "aprovados_recentes":sum(r["aprovado_recente"] for r in result["limiares"]),
           "source_scope":"LOCAL_UNVERIFIED","model_fit":models,"gate_fit":gates}
        atomic(a.report/"final.json",final)
        log(f"FINALIZADO MED_TRAJ V2; historico={final['aprovados_historicos']}/2 recente={final['aprovados_recentes']}/2; nenhum PID atribuido")

if __name__=="__main__":main()
