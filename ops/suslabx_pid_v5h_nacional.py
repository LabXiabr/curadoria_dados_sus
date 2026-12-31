#!/usr/bin/env python3
"""V5H: append-only national experimental ledgers, reuse V5G APAC IQ evidence.
AQ/AR 2008–26; PA 0304 all available; PA 0604 before 2025.
Never modifies V5G or original/production data; no independent labels or ML.
"""
import os
os.umask(0o077)
import argparse,csv,hashlib,json,re,shutil,subprocess,tarfile,time
from collections import defaultdict
from pathlib import Path
import suslabx_pid_v5f_nacional as f
import suslabx_pid_v5g_persistencia as g
from suslabx_pid_v5f_nacional import (need,log,q,pq,h,st,verify,rd,atomic,bind,tsv,query,run,copy,private,status,guard,con,
 UF,SUBS,MONTHS,MAP_SHA,REF_PREFIX,absent,valid,pcode,auth_ok,sx,age,cid,table,make_map,profile_sql,rollup,SSH,SCP)
G_PIN='ebd777f35ce113cc277cf1dfa62861313ce4023ad659e9b0165845fc59a099c7'
G_SOURCE=Path('/var/tmp/erlen_v5g_bureta_ferre')
G_IQ=Path('/var/tmp/erlen_v5g_pipeta_ferre')
CV=g.CV
IQV=g.IQV
KEYS=('sub','pcdt','cid3','procgrp')
QKEY=('uf','ano','escopo','sub','pcdt','procgrp')
SCOPE='AQ/AR and PA 0304 all available 2008–2026, PA 0604 2008–2024; V5G AM/recent PA reused'
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True).encode()).hexdigest()
def invhash(inv):return digest(sorted((list(k),v) for k,v in inv.items()))
def inventory(root):
    inv=defaultdict(list);seen=set()
    for p in sorted(root.rglob('*.parquet')):
        rel=p.relative_to(root);s=rel.parts[0].upper()
        if s not in SUBS+('PA',):continue
        z=dict(x.split('=',1) for x in rel.parts[:-1] if '=' in x);u=z.get('uf','').upper();c=z.get('competencia','')
        if u not in UF or c not in MONTHS:continue
        key=(s,u,c,p.name.lower());need(key not in seen,'duplicate physical source');seen.add(key)
        need(p.resolve().is_relative_to(root),'source outside snapshot');inv[s,u,c].append(st(p.resolve()))
    return inv
def scope_g(inv):return {k:v for k,v in inv.items() if k[0]!='PA' or k[2]>='202501'}
def gmarker(a,uf,c,fs):
    p=a.gsource/'private'/'month'/uf/c/'done.json'
    expected=any(fs[s] for s in SUBS) or bool(c>='202501' and fs['PA'])
    if not expected:
        need(not p.exists(),'unexpected V5G month');return None,None
    need(p.is_file(),'missing V5G checkpoint')
    z=rd(p);old={s:fs[s] if s!='PA' or c>='202501' else [] for s in SUBS+('PA',)}
    need(z['fp']['code']==G_PIN and z['fp']['sources']==old,'V5G month lineage')
    verify(z['files']);return p,z

def month(a,db,inv,uf,c,root,fixture=False):
    folder=private(a.output/'private'/'month'/uf/c);mark=folder/'done.json'
    fs={s:sorted(inv.get((s,uf,c),[])) for s in SUBS+('PA',)}
    gp,gz=(None,None) if fixture else gmarker(a,uf,c,fs)
    fp=dict(code=h(__file__),map=MAP_SHA,uf=uf,comp=c,sources=fs,v5g=h(gp) if gp else None)
    if mark.exists():
        z=rd(mark);need(z['fp']==fp,'checkpoint mismatch');verify(z['files']);return z
    verify([x for z in fs.values() for x in z])
    complete=all(fs[s] for s in SUBS);ap=[]
    for s in SUBS:
        if not fs[s]:continue
        p=g.project(db,fs[s],g.AP,('ap_cnspcn',),root)
        ap.append(f"""SELECT {q(s)} sub,{q(c)} comp,ap_cmp cmp,ap_autoriz auth,
        CASE WHEN regexp_full_match(ap_gestao,'[0-9]{{6,7}}') THEN left(ap_gestao,2) END gestor,
        ap_cnspcn raw,{cid('ap_cidpri')} cid,{pcode('ap_pripal')} procgrp,{sx('ap_sexo')} sx,{g.ap_age()} age,
        source_file,source_row,sha256(CASE WHEN {q(s)}='AM' THEN 'am:row:v5a:' ELSE {q(s.lower()+':row:v5g:')} END||source_file||':'||source_row::VARCHAR) row_id FROM ({p})""")
    if ap:table(db,'h_ap0',' UNION ALL '.join(ap))
    else:run(db,'CREATE OR REPLACE TEMP TABLE h_ap0(sub VARCHAR,comp VARCHAR,cmp VARCHAR,auth VARCHAR,gestor VARCHAR,raw VARCHAR,cid VARCHAR,procgrp VARCHAR,sx INTEGER,age INTEGER,source_file VARCHAR,source_row BIGINT,row_id VARCHAR)')
    table(db,'h_ap1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
       {absent('raw')} missing_raw,{valid('raw')} valid_raw,
       CASE WHEN {valid('raw')} THEN 'R_'||sha256({q(REF_PREFIX)}||raw) END own_ref,
       coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp,false) key_ok
       FROM h_ap0 a LEFT JOIN pcdts m USING(cid)""")
    table(db,'h_keys',"""SELECT gestor,auth,cmp,count(DISTINCT raw) FILTER(WHERE NOT missing_raw) nraw,min(own_ref) own_ref,
       bit_or(sx) sm,count(*) FILTER(WHERE sub='AM' AND procgrp='0604') a0604,
       count(*) FILTER(WHERE sub IN ('AQ','AR') AND procgrp='0304') a0304
       FROM h_ap1 WHERE key_ok GROUP BY ALL""")
    # Same ORIGINAL/C/U as V5G for AQ/AR, no invented oncology S or M/G.
    table(db,'h_onco0',f"""SELECT a.*,coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
       coalesce(k.nraw>1 OR k.sm=3,false) conflict,(NOT a.missing_raw AND NOT a.valid_raw) invalid_raw,
       CASE WHEN a.valid_raw THEN 'ORIGINAL'
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN 'C' ELSE 'U' END classe_base,
       CASE WHEN a.valid_raw THEN a.own_ref
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN k.own_ref ELSE 'U_'||a.row_id END pid_base
       FROM h_ap1 a LEFT JOIN h_keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp WHERE a.sub IN ('AQ','AR')""")
    table(db,'h_onco',"""SELECT *,classe_base classe_exp,pid_base pid_exp,
       CASE WHEN classe_base IN ('ORIGINAL','C') THEN 'ADMIN_CQ_PENDENTE' ELSE 'SEM_VINCULO' END status_exp,NULL::DOUBLE q05,NULL::DOUBLE q20 FROM h_onco0""")
    # Only historical PA 0604 may inherit the exact existing AM episode/candidate,
    # with no new candidate and no individual probability transfer.
    if c<'202501' and fs['AM'] and gz:
        p=gp.parent/'AM.parquet';need(st(p) in gz['files'],'prior AM ledger lineage')
        run(db,'CREATE OR REPLACE TEMP VIEW h_am_prev AS SELECT * FROM '+pq([p]))
        n=db.execute("SELECT count(*) FROM h_ap1 WHERE sub='AM'").fetchone()[0]
        need(db.execute('SELECT count(*),count(DISTINCT row_id) FROM h_am_prev').fetchone()==(n,n),'AM ledger grain')
        need(db.execute("""SELECT count(*) FROM (SELECT * FROM h_ap1 WHERE sub='AM') a LEFT JOIN h_am_prev b USING(row_id)
           WHERE b.row_id IS NULL OR a.source_file<>b.source_file OR a.source_row<>b.source_row
            OR (a.valid_raw AND (b.classe_base<>'ORIGINAL' OR b.pid_base<>a.own_ref))""").fetchone()[0]==0,'AM ledger physical identity')
        table(db,'h_amvote',"""SELECT a.gestor,a.auth,a.cmp,
          count(DISTINCT b.pid_base) n_base,min(b.pid_base) p_base,bool_and(b.classe_base='S') all_s,
          count(DISTINCT b.pid_experimental) n_exp,min(b.pid_experimental) p_exp,min(b.classe_experimental) t_exp,
          bool_and(b.classe_experimental IN ('M','G') AND b.status_exp='V5E_CANDIDATO') all_cand,
          count(DISTINCT b.classe_experimental) n_type
          FROM h_ap1 a JOIN h_am_prev b USING(row_id) WHERE a.sub='AM' AND a.key_ok GROUP BY ALL""")
    else:
        run(db,'CREATE OR REPLACE TEMP TABLE h_amvote(gestor VARCHAR,auth VARCHAR,cmp VARCHAR,n_base BIGINT,p_base VARCHAR,all_s BOOLEAN,n_exp BIGINT,p_exp VARCHAR,t_exp VARCHAR,all_cand BOOLEAN,n_type BIGINT)')
    rs=query(db,g.count_g('h_onco'))
    if gz:
        need(rollup(rs,list(KEYS),CV)==rollup([r for r in gz['counts'] if r['sub'] in ('AQ','AR')],['sub','pcdt','cid3','procgrp'],CV),'V5G AQ/AR count drift')
    artifacts=[];rows={}
    for s in ('AQ','AR'):
        if fs[s]:
            p=folder/(s+'.parquet');src=f"(SELECT * FROM h_onco WHERE sub={q(s)})"
            copy(db,p,g.ledger_sql(src,uf));rows[s]=g.check_count(db,src,p);artifacts.append(p)
    prof=[profile_sql('('+g.baseline_projection('h_onco')+')',c)]
    cprof=[profile_sql('('+g.cand_projection('h_onco')+')',c)]
    if fs['PA']:
        p=g.project(db,fs['PA'],g.PA,('pa_proc_id','pa_autoriz','pa_gestao','pa_cmp','pa_docorig'),root)
        filt="IN ('0604','0304')" if c<'202501' else "='0304'"
        table(db,'h_pa0',f"""SELECT 'PA' sub,{q(c)} comp,pa_cmp cmp,pa_autoriz auth,
          CASE WHEN regexp_full_match(pa_gestao,'[0-9]{{6,7}}') THEN left(pa_gestao,2) END gestor,
          pa_docorig doc,{cid('pa_cidpri')} cid,{pcode('pa_proc_id')} procgrp,{sx('pa_sexo')} sx,{age('pa_idade')} age,
          source_file,source_row,sha256('pa:row:v5g:'||source_file||':'||source_row::VARCHAR) row_id FROM ({p})
          WHERE {pcode('pa_proc_id')} {filt}""")
        table(db,'h_pa1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
          coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp AND doc IN ('P','S'),false) key_ok FROM h_pa0 a LEFT JOIN pcdts m USING(cid)""")
        table(db,'h_pa2',f"""SELECT a.*,false missing_raw,false invalid_raw,
          coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
          coalesce(k.nraw>1 OR k.sm=3 OR (a.sx>0 AND k.sm>0 AND a.sx<>k.sm),false) conflict,
          coalesce({str(complete).lower()} AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 AND
            (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND ((a.procgrp='0604' AND k.a0604>0) OR (a.procgrp='0304' AND k.a0304>0)),false) c_ok,
          coalesce({str(complete).lower()} AND a.key_ok AND k.nraw=0 AND k.sm<>3 AND
            (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND a.procgrp='0604' AND k.a0604>0,false) am_unlinked,
          k.own_ref,v.n_base,v.p_base,v.all_s,v.n_exp,v.p_exp,v.t_exp,v.all_cand,v.n_type
          FROM h_pa1 a LEFT JOIN h_keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp
          LEFT JOIN h_amvote v ON a.key_ok AND a.gestor=v.gestor AND a.auth=v.auth AND a.cmp=v.cmp""")
        table(db,'h_pa3',"""SELECT *,CASE WHEN c_ok THEN 'C' WHEN am_unlinked AND all_s AND n_base=1 THEN 'S' ELSE 'U' END classe_base,
          CASE WHEN c_ok THEN own_ref WHEN am_unlinked AND all_s AND n_base=1 THEN p_base ELSE 'U_'||row_id END pid_base,
          coalesce(am_unlinked AND all_cand AND n_exp=1 AND n_type=1,false) cand_ok FROM h_pa2""")
        table(db,'h_pa',"""SELECT *,CASE WHEN cand_ok THEN t_exp ELSE classe_base END classe_exp,
          CASE WHEN cand_ok THEN p_exp ELSE pid_base END pid_exp,
          CASE WHEN cand_ok THEN 'V5E_AM_UNANIME_HIST' WHEN c_ok THEN 'ADMIN_CQ_PENDENTE' ELSE 'SEM_VINCULO' END status_exp,
          NULL::DOUBLE q05,NULL::DOUBLE q20 FROM h_pa3""")
        pa=query(db,g.count_g('h_pa'));rs+=pa
        if c>='202501' and not fixture:
            _,fz=g.marker_v5f(uf,c,fs)
            k=['sub','pcdt','cid3','procgrp'];v=['registros','originais','recuperaveis_c','nao_resolvidos','chaves_avaliadas','conflitos']
            need(rollup(pa,k,v)==rollup([r for r in fz['counts'] if r['sub']=='PA' and r['procgrp']=='0304'],k,v),'V5F PA0304 drift')
        for proc in ('0304','0604') if c<'202501' else ('0304',):
            p=folder/('PA'+proc+'.parquet');src=f"(SELECT * FROM h_pa WHERE procgrp={q(proc)})"
            copy(db,p,g.ledger_sql(src,uf));rows['PA'+proc]=g.check_count(db,src,p);artifacts.append(p)
        need(sum(rows.get('PA'+j,0) for j in ('0304','0604'))==db.execute('SELECT count(*) FROM h_pa0').fetchone()[0],'PA conservation')
        prof.append(profile_sql('('+g.baseline_projection('h_pa')+')',c))
        cprof.append(profile_sql('('+g.cand_projection('h_pa')+')',c))
    p=folder/'profiles.parquet'
    copy(db,p,"SELECT 'ADMIN' lay,* FROM ("+' UNION ALL '.join(prof)+") UNION ALL SELECT 'CAND' lay,* FROM ("+' UNION ALL '.join(cprof)+')')
    artifacts.append(p)
    need(db.execute(f"SELECT coalesce(sum(n) FILTER(WHERE lay='ADMIN'),0),coalesce(sum(n) FILTER(WHERE lay='CAND'),0) FROM {pq([p])}").fetchone()==(sum(r['originais']+r['recuperaveis_c'] for r in rs),sum(r['candidatos_m']+r['candidatos_g'] for r in rs)),'profile conservation')
    need(sum(rows.values())==sum(r['registros'] for r in rs),'new row conservation')
    for r in rs:r['uf']=uf;r['ano']=c[:4]
    verify([x for z in fs.values() for x in z])
    z=dict(fp=fp,files=[st(p) for p in artifacts],counts=rs,rows=rows);atomic(mark,z)
    log('V5H_MONTH',uf,c,rows);return z

def report_source(a,inv):
    rs=[];paths=[];dm=set()
    for p in sorted((a.output/'private'/'month').glob('*/*/done.json')):
        z=rd(p);rs+=z['counts'];u=z['fp']['uf'];c=z['fp']['comp'];dm.add((u,c))
        for path,n,t in z['files']:
            s=Path(path).stem
            if s in z['rows']:paths.append(dict(uf=u,comp=c,sub=s,rows=z['rows'][s],bytes=n))
    avail=[]
    for u in UF:
      for c in MONTHS:
       for s in ('AQ','AR','PA0304','PA0604'):
        if s=='PA0604' and c>='202501':state='REUSE_V5G' if inv.get(('PA',u,c)) else 'NO_SOURCE'
        else:state=('DONE' if (u,c) in dm else 'PENDING') if inv.get(('PA' if s.startswith('PA') else s,u,c)) else 'NO_SOURCE'
        avail.append(dict(uf=u,comp=c,sub=s,status=state))
    tsv(a.output/'competencias.tsv',avail);tsv(a.output/'persistencia.tsv',paths)
    def add(z):
        n=z['registros'];z['pct_admin']=100*(z['originais']+z['recuperaveis_c'])/n if n else None;return z
    for name,keys in [('uf_ano.tsv',['uf','ano','sub','procgrp']),('pcdt_ano.tsv',['uf','ano','sub','pcdt','procgrp']),('cid3_ano.tsv',['uf','ano','sub','cid3','procgrp'])]:
        tsv(a.output/name,[add(z) for z in rollup(rs,keys,CV)])
    total={s:sum(r['rows'] for r in paths if r['sub']==s) for s in ('AQ','AR','PA0304','PA0604')}
    return len(dm),total

def bundle(a,db,u,y):
    key=u+'_'+y;dest=private(a.output/'bundles'/key);ready=a.output/'ready'/f'{key}.json'
    zs=[rd(p) for p in sorted((a.output/'private'/'month'/u).glob(y+'*/done.json'))]
    need(zs,'empty bundle');fp=digest([z['fp'] for z in zs])
    if ready.exists():
        j=rd(ready);need(j['fingerprint']==fp and j['code']==h(__file__),'bundle lineage');return
    paths=[r[0] for z in zs for r in z['files'] if Path(r[0]).name=='profiles.parquet']
    copy(db,dest/'profiles.parquet','SELECT * FROM '+pq(paths))
    atomic(dest/'counts.json',dict(counts=[r for z in zs for r in z['counts']]))
    fs={p.name:dict(size=p.stat().st_size,sha256=h(p)) for p in (dest/'profiles.parquet',dest/'counts.json')}
    atomic(ready,dict(key=key,uf=u,ano=y,code=h(__file__),fingerprint=fp,files=fs));log('V5H_BUNDLE',key,sum(x['size'] for x in fs.values()))

def source(a):
    gm=rd(a.gsource/'manifest.json');gs=rd(a.gsource/'status.json')
    need(gm['code']==G_PIN and gs['status']=='V5G_COMPLETE','V5G source not complete')
    root=Path(gm['source']).resolve();inv=inventory(root)
    need(invhash(scope_g(inv))==gm['inventory_sha'],'V5G snapshot changed')
    bind(a.output/'manifest.json',dict(version='V5H',code=h(__file__),map=MAP_SHA,source=str(root),inventory_sha=invhash(inv),v5g=h(a.gsource/'manifest.json'),scope=SCOPE))
    private(a.output/'ready');private(a.output/'bundles');private(a.output/'quality')
    # Surface absent historical PA sources; never imply zero records or substitute another snapshot.
    avail=[dict(uf=u,ano=str(y),pa_months=sum(bool(inv.get(('PA',u,f'{y}{m:02d}'))) for m in range(1,13))) for u in UF for y in range(2008,2027)]
    tsv(a.output/'inventario_pa.tsv',avail);log('V5H_PA_HIST_MONTHS',sum(r['pa_months'] for r in avail if r['ano']<'2025'))
    years=['2026','2025','2024']+[str(y) for y in range(2023,2007,-1)]
    units=[]
    for y in years:
      for u in sorted(UF,key=lambda u:sum(x[1] for c in MONTHS if c.startswith(y) for s in SUBS+('PA',) for x in inv.get((s,u,c),[]))):
        cs=[c for c in MONTHS if c.startswith(y) and any(inv.get((s,u,c)) for s in ('AQ','AR','PA'))]
        if cs:units.append((u,y,cs))
    planned=sum(len(cs) for _,_,cs in units);done,tot=report_source(a,inv)
    db=con(a);make_map(db,rd(a.mapping))
    try:
        for u,y,cs in units:
            for c in cs:
                guard(a);was=(a.output/'private'/'month'/u/c/'done.json').exists();z=month(a,db,inv,u,c,root)
                if not was:
                    done+=1
                    for s,n in z['rows'].items():tot[s]+=n
                status(a,'V5H_RUNNING',stage='PERSISTENCIA',uf=u,ano=y,active=c,months_done=done,months_planned=planned,rows=tot)
            bundle(a,db,u,y)
            if len(list((a.output/'ready').glob('*.json')))%32==0:report_source(a,inv)
        done,tot=report_source(a,inv);need(done==planned,'monthly coverage')
        status(a,'V5H_COMPLETE',stage='SOURCE_COMPLETE',months_done=done,months_planned=planned,rows=tot,production_ready=False)
    finally:report_source(a,inv);db.close()

# ---------- incremental IQ on pipeta; reuse V5G annual / historic sidecars ----------
def remote_state(a):
    need(re.fullmatch(r'/var/tmp/erlen_v5h_bureta_[a-zA-Z0-9_-]+',a.remote) is not None,'remote path')
    need(re.fullmatch(r'[0-9]{8}_[0-9]{6}',a.run_id) is not None,'run id')
    cmd=f"find {a.remote}/ready -maxdepth 1 -type f -name '*.json' -printf '%f\\n' 2>/dev/null; echo __STATUS__; cat {a.remote}/status.json 2>/dev/null || true; echo __FIM__; test ! -s \"$HOME/pid_v5h_bureta_{a.run_id}_FIM.txt\" || echo FINISHED"
    r=subprocess.run(SSH+['bureta',cmd],capture_output=True,text=True,timeout=90)
    if r.returncode:raise OSError('SSH source')
    ls,txt=r.stdout.split('__STATUS__',1);txt,fin=txt.split('__FIM__',1)
    keys=sorted({v[:-5] for v in ls.splitlines() if re.fullmatch(r'[A-Z]{2}_20\d{2}\.json',v)},key=lambda k:(-int(k[3:]),k[:2]))
    try:s=json.loads(txt)
    except json.JSONDecodeError:s={}
    if s.get('run_id')!=a.run_id:return [],dict(run_id=a.run_id,status='V5H_FAILED') if 'FINISHED' in fin else {}
    if 'FINISHED' in fin and s.get('status') not in ('V5H_COMPLETE','V5H_BUDGET_STOP','V5H_FAILED'):s['status']='V5H_FAILED'
    return keys,s
def pull(a,key):
    folder=private(a.output/'private'/'input'/key);ready=folder/'ready.json';t=folder/'ready.incoming'
    if ready.exists():
        x=rd(ready);need(x['code']==h(__file__) and all((folder/n).is_file() and (folder/n).stat().st_size==z['size'] and h(folder/n)==z['sha256'] for n,z in x['files'].items()),'local bundle changed');return folder
    subprocess.run(SCP+[f'bureta:{a.remote}/ready/{key}.json',str(t)],check=True,timeout=90)
    x=rd(t);need(x['key']==key and x['code']==h(__file__) and set(x['files'])=={'profiles.parquet','counts.json'},'unexpected H bundle')
    for n,z in x['files'].items():
        guard(a);p=folder/n
        if not(p.exists() and p.stat().st_size==z['size'] and h(p)==z['sha256']):
            need(shutil.disk_usage(folder).free-z['size']>=120*10**9,'input space')
            tmp=p.with_suffix('.incoming');subprocess.run(SCP+[f'bureta:{a.remote}/bundles/{key}/{n}',str(tmp)],check=True,timeout=1800)
            need(tmp.stat().st_size==z['size'] and h(tmp)==z['sha256'],'bundle checksum');os.replace(tmp,p)
    os.replace(t,ready);return folder
def prior_input(a,key):
    p=a.giq/'private'/'input'/key;mark=p/'ready.json'
    if not mark.exists():return None
    x=rd(mark);need(x['key']==key and x['code']==G_PIN,'G input ready')
    z=rd(a.giq/'private'/'quality'/key/'done.json')
    need(z['fp']['inputs']==[h(mark)] and z['fp']['code']==G_PIN,'G profile to IQ lineage')
    for n,v in x['files'].items():
        need((p/n).is_file() and (p/n).stat().st_size==v['size'] and h(p/n)==v['sha256'],'G profile fingerprint')
    return p
def prior_quality(a,key):
    folder=a.giq/'private'/'quality'/key;mark=folder/'done.json'
    if not mark.exists():return None
    z=rd(mark);p=folder/'clusters.parquet';need(z['fp']['code']==G_PIN,'G quality code')
    need(st(p)==z['artifact'] and h(p)==z['sha256'],'G cluster quality fingerprint')
    if key.endswith('_HIST'):
        wanted=[a.giq/'private'/'input'/f'{key[:2]}_{y}'/'ready.json' for y in range(2015,2027)]
        need(all(p.is_file() for p in wanted) and z['fp']['inputs']==[h(p) for p in wanted],'G historical quality lineage')
    else:
        m=a.giq/'private'/'input'/key/'ready.json';need(m.is_file() and z['fp']['inputs']==[h(m)],'G annual quality lineage')
    return p
AX=('iq_admin_sem_temporal','iq_admin_falha_temporal','iq_admin_falha_documentacao','iq_admin_falha_sexo','iq_admin_falha_autorizacao')
QVAL=IQV+AX
def qroll(db,prof,quality,rs,uf,yr,scope):
    # Profile input is restricted to new ledgers or new+old disjoint scopes.
    # PA never defines/refines cluster quality; it inherits quality from APAC evidence only.
    if quality:
        table(db,'h_qa',f"SELECT * FROM {pq([quality])} WHERE camada='ADMIN'")
        table(db,'h_qe',f"SELECT * FROM {pq([quality])} WHERE camada='EXP'")
    else:
        # no APAC evidence for a PA-only partition: every non-U profile must be zero
        need(db.execute(f'SELECT count(*) FROM {prof}').fetchone()[0]==0,'profile without APAC quality')
        return [dict(uf=uf,ano=yr,escopo=scope,**r,**{k:0 for k in QVAL if k.startswith('iq_')}) for r in rollup(rs,list(KEYS),CV)]
    need(db.execute(f"""SELECT count(*) FROM {prof} p LEFT JOIN h_qa a USING(ref) LEFT JOIN h_qe e USING(ref)
       WHERE (p.lay='ADMIN' AND a.ref IS NULL) OR (p.lay='CAND' AND e.ref IS NULL)""").fetchone()[0]==0,'missing cluster quality lineage')
    table(db,'h_qc',f"""WITH x AS (
      SELECT p.*,a.iq_n_dim_obs ad_dim,a.iq_pid_radar_obs ad_rad,a.iq_pid_min_obs ad_min,
        a.q_temporal_obs ad_tmp,a.q_documentacao_obs ad_doc,a.q_sexo_obs ad_sex,a.q_autorizacao_obs ad_aut,
        coalesce(a.q_sexo_obs=0 OR a.q_temporal_obs=0 OR a.n_conflict>0,false) ad_conf,
        CASE WHEN e.ref IS NOT NULL THEN e.iq_n_dim_obs ELSE a.iq_n_dim_obs END ep_dim,
        CASE WHEN e.ref IS NOT NULL THEN e.iq_pid_radar_obs ELSE a.iq_pid_radar_obs END ep_rad,
        CASE WHEN e.ref IS NOT NULL THEN e.iq_pid_min_obs ELSE a.iq_pid_min_obs END ep_min,
        CASE WHEN e.ref IS NOT NULL THEN coalesce(e.q_sexo_obs=0 OR e.q_temporal_obs=0 OR e.n_conflict>0,false) ELSE coalesce(a.q_sexo_obs=0 OR a.q_temporal_obs=0 OR a.n_conflict>0,false) END ep_conf
      FROM {prof} p LEFT JOIN h_qa a USING(ref) LEFT JOIN h_qe e USING(ref))
      SELECT sub,pcdt,cid3,procgrp,sum(n) FILTER(WHERE lay='ADMIN')::BIGINT adm,sum(n) FILTER(WHERE lay='CAND')::BIGINT cand,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_dim=4)::BIGINT iq_admin_avaliado,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_rad>.95 AND ad_min>=.95 AND NOT ad_conf)::BIGINT iq_admin_obs95,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_conf)::BIGINT iq_admin_conflito,
      sum(n) FILTER(WHERE ep_dim=4)::BIGINT iq_exp_avaliado,
      sum(n) FILTER(WHERE ep_rad>.95 AND ep_min>=.95 AND NOT ep_conf)::BIGINT iq_exp_obs95,
      sum(n) FILTER(WHERE ep_conf)::BIGINT iq_exp_conflito,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_tmp IS NULL)::BIGINT iq_admin_sem_temporal,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_tmp=0)::BIGINT iq_admin_falha_temporal,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_doc<.95)::BIGINT iq_admin_falha_documentacao,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_sex<.95)::BIGINT iq_admin_falha_sexo,
      sum(n) FILTER(WHERE lay='ADMIN' AND ad_aut<.95)::BIGINT iq_admin_falha_autorizacao
      FROM x GROUP BY ALL""")
    lookup={tuple(r[t] for t in KEYS):r for r in query(db,'SELECT * FROM h_qc')}
    out=[]
    for r in rollup(rs,list(KEYS),CV):
        v=lookup.get(tuple(r[t] for t in KEYS),{})
        need(r['originais']+r['recuperaveis_c']==int(v.get('adm') or 0),'IQ admin count')
        need(r['candidatos_m']+r['candidatos_g']==int(v.get('cand') or 0),'IQ candidate count')
        out.append(dict(uf=uf,ano=yr,escopo=scope,**r,**{k:int(v.get(k) or 0) for k in QVAL if k.startswith('iq_')}))
    need(len(lookup)<=len(out),'profile coverage');return out
def prof_counts(folder,prior=None):
    p=pq([folder/'profiles.parquet']) if folder else None
    rs=rd(folder/'counts.json')['counts'] if folder else []
    if prior:
        # G supplies AM and already persisted 2025–26 PA only.
        p0=f"""(SELECT 'ADMIN' lay,* FROM {pq([prior/'admin.parquet'])} WHERE sub IN ('AM','PA')
          UNION ALL SELECT 'CAND' lay,* FROM {pq([prior/'cand.parquet'])} WHERE sub IN ('AM','PA'))"""
        p=f'(SELECT * FROM {p} UNION ALL SELECT * FROM {p0})' if p else p0
        rs=rs+[r for r in rd(prior/'counts.json')['counts'] if r['sub'] in ('AM','PA')]
    need(p is not None,'no profile');return p,rs
def quality_year(a,db,key,folder):
    dest=private(a.output/'private'/'annual'/key);mark=dest/'done.json'
    p=prior_quality(a,key)
    fp=dict(code=h(__file__),input=h(folder/'ready.json'),g_quality=h(p) if p else None)
    if mark.exists():
        z=rd(mark);need(z['fp']==fp,'annual QC checkpoint changed');return z
    pr,rs=prof_counts(folder)
    result=qroll(db,pr,p,rs,key[:2],key[3:],'UF_ANO')
    z=dict(fp=fp,rows=result);atomic(mark,z);log('V5H_IQ',key,len(result));return z
def quality_window(a,db,u,yearset,folders):
    # 2015–26 reuses the exact existing G cluster table; 2024–26 adds a
    # shorter window based on SAME frozen APAC evidence, no additional ML.
    short=yearset=='RECENT';years=list(range(2024,2027)) if short else list(range(2015,2027))
    dest=private(a.output/'private'/'window'/f'{u}_{yearset}');mark=dest/'done.json'
    gp={y:prior_input(a,f'{u}_{y}') for y in years}
    need(all(gp.values()),'window missing V5G input')
    hp={y:folders.get(f'{u}_{y}') for y in years}
    scope='UF_2024_2026_RETROSPECTIVO' if short else 'UF_2015_2026_RETROSPECTIVO'
    old=None if short else prior_quality(a,u+'_HIST')
    need(short or old is not None,'historical G quality missing')
    fp=dict(code=h(__file__),g=[h(gp[y]/'ready.json') for y in years],h=[h(hp[y]/'ready.json') if hp[y] else None for y in years],old=h(old) if old else None)
    if mark.exists():
        z=rd(mark);need(z['fp']==fp,'window checkpoint changed')
        if short:need(st(dest/'clusters.parquet')==z['artifact'] and h(dest/'clusters.parquet')==z['sha256'],'window quality artifact')
        return z
    p=g.compute_iq(db,dest,[gp[y] for y in years]) if short else old
    rs=[]
    for y in (years if short else [2025,2026]):
        guard(a)
        # Full integrated G+H denominators in both retrospective windows,
        # same PCDT and record grain; no double counting of recent PA.
        pr,c=prof_counts(hp[y],gp[y]);rs+=qroll(db,pr,p,c,u,str(y),scope)
    z=dict(fp=fp,rows=rs)
    if short:z.update(artifact=st(p),sha256=h(p))
    atomic(mark,z);log('V5H_WINDOW',u,yearset,len(rs));return z
def deliver_recent(a,u,z):
    need(u in UF,'UF');dest=a.output/'private'/'window'/f'{u}_RECENT';receipt=dest/'delivered.json'
    remote=f'{a.remote}/quality/{u}_RECENT';p=Path(z['artifact'][0]);sha=z['sha256']
    if receipt.exists() and rd(receipt)['sha256']==sha:
        if subprocess.run(SSH+['bureta',f"test -s {remote}/clusters.parquet && grep -Fq {sha} {remote}/ready.json"],timeout=90).returncode==0:return
    guard(a)
    subprocess.run(SSH+['bureta',f"umask 077; mkdir -p {remote}; chmod 700 {remote}; test \"$(df -PB1 {remote} | awk 'NR==2{{print $4}}')\" -gt {120*10**9+p.stat().st_size}"],check=True,timeout=90)
    tmp=f'{remote}/clusters.{a.run_id}.incoming'
    subprocess.run(SCP+[str(p),f'bureta:{tmp}'],check=True,timeout=1800)
    subprocess.run(SSH+['bureta',f"echo '{sha}  {tmp}' | sha256sum -c - >/dev/null && mv -f {tmp} {remote}/clusters.parquet"],check=True,timeout=1800)
    x=dict(key=u+'_RECENT',version='V5H',scope='UF_2024_2026_RETROSPECTIVO',sha256=sha,bytes=p.stat().st_size,production_ready=False)
    t=dest/'return.json';atomic(t,x)
    subprocess.run(SCP+[str(t),f'bureta:{remote}/ready.{a.run_id}.incoming'],check=True,timeout=90)
    subprocess.run(SSH+['bureta',f'mv -f {remote}/ready.{a.run_id}.incoming {remote}/ready.json'],check=True,timeout=90);atomic(receipt,x)
    log('V5H_RETURNED',u+'_RECENT')
def iq_report(a):
    rs=[];win=[];ret=[]
    for p in sorted((a.output/'private'/'annual').glob('*/done.json')):rs+=rd(p)['rows']
    for p in sorted((a.output/'private'/'window').glob('*/done.json')):
        z=rd(p);win+=z['rows']
        if p.parent.name.endswith('_RECENT'):ret.append(dict(key=p.parent.name,returned=(p.parent/'delivered.json').exists(),bytes=z['artifact'][1]))
    for pref,rows in [('iq',rs),('janela',win)]:
        for name,keys in [('pcdt_ano.tsv',list(QKEY)),('cid3_ano.tsv',['uf','ano','escopo','sub','cid3','procgrp']),('uf_ano.tsv',['uf','ano','escopo','sub','procgrp'])]:
            tsv(a.output/(pref+'_'+name),[g.add_q(r) for r in rollup(rows,keys,QVAL)])
    tsv(a.output/'quality_returned.tsv',ret)
def iq(a):
    gm=rd(a.giq/'manifest.json');gs=rd(a.giq/'status.json')
    need(gm['code']==G_PIN and gs['status']=='V5G_COMPLETE' and gs['historical_done']==27 and gs['bundles_done']==513,'G IQ not complete')
    bind(a.output/'manifest.json',dict(version='V5H',mode='iq',code=h(__file__),g=h(a.giq/'manifest.json'),remote=a.remote))
    db=con(a);done={};hist=set();recent=set();last=-1
    try:
        # Annual QC and windows are queued as soon as their inputs exist, so
        # pipeta need not wait for the last historical PA partition.
        while True:
            guard(a)
            try:ks,s=remote_state(a)
            except (OSError,subprocess.TimeoutExpired):status(a,'V5H_RUNNING',stage='WAIT_SOURCE_SSH',bundles_done=len(done));time.sleep(60);continue
            for k in ks:
                if k in done:continue
                guard(a);status(a,'V5H_RUNNING',stage='IQ_ANUAL',active=k,bundles_done=len(done),bundles_ready=len(ks))
                try:folder=pull(a,k)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired,OSError):
                    log('V5H_TRANSFER_RETRY',k);continue
                quality_year(a,db,k,folder);done[k]=folder
                if len(done)%24==0:iq_report(a)
            terminal=s.get('run_id')==a.run_id and s.get('status') in ('V5H_COMPLETE','V5H_FAILED','V5H_BUDGET_STOP')
            finished=False
            if terminal:
                k2,s2=remote_state(a)
                finished=s2.get('run_id')==a.run_id and set(k2)<=set(done)
            for u in UF:
                for label,ys,seen in [('HIST',(2025,2026),hist),('RECENT',(2024,2025,2026),recent)]:
                    if u in seen:continue
                    # If source is complete, absent H units are legitimate G-only scopes.
                    if not all(f'{u}_{y}' in done for y in ys) and not (finished and s2.get('status')=='V5H_COMPLETE'):continue
                    guard(a);status(a,'V5H_RUNNING',stage='WINDOW_'+label,uf=u,bundles_done=len(done),historical_done=len(hist),recent_done=len(recent))
                    z=quality_window(a,db,u,label,done)
                    if label=='RECENT':
                        try:deliver_recent(a,u,z)
                        except (subprocess.CalledProcessError,subprocess.TimeoutExpired,OSError):
                            log('V5H_DELIVERY_RETRY',u);continue
                    seen.add(u)
            now=len(done)+len(hist)+len(recent)
            if now!=last:iq_report(a);last=now
            if finished:
                if s2.get('status')!='V5H_COMPLETE':
                    status(a,'V5H_PARTIAL_SOURCE',stage='IQ_PARTIAL',bundles_done=len(done),historical_done=len(hist),recent_done=len(recent),source_status=s2.get('status'));return
                if len(hist)!=27 or len(recent)!=27:
                    status(a,'V5H_RUNNING',stage='WAIT_WINDOW_DELIVERY',historical_done=len(hist),recent_done=len(recent));time.sleep(60);continue
                status(a,'V5H_COMPLETE',stage='IQ_AND_WINDOWS_COMPLETE',bundles_done=len(done),bundles_ready=len(done),historical_done=len(hist),recent_done=len(recent),production_ready=False,source_status='V5H_COMPLETE');break
            status(a,'V5H_RUNNING',stage='WAIT_SOURCE_BUNDLE',bundles_done=len(done),bundles_ready=len(ks),historical_done=len(hist),recent_done=len(recent));time.sleep(60)
    finally:iq_report(a);db.close()

def audit(a):
    """Second read-only pass over materialized ledgers; same-grain and PA scope disjointness checks.
    Source status remains authoritative for pipeta during this independent operational stage.
    """
    source=rd(a.output/'status.json');need(source['status']=='V5H_COMPLETE','source not complete')
    marks=sorted((a.output/'private'/'month').glob('*/*/done.json'))
    need(len(marks)==source['months_done']==source['months_planned'],'audit source coverage')
    dest=private(a.output/'private'/'audit');db=con(a)
    def report(state,done):
        rows=[rd(p) for p in sorted(dest.glob('*/*.json'))]
        tsv(a.output/'auditoria_ledgers.tsv',rows)
        atomic(a.output/'audit_status.json',dict(status=state,completed=done,planned=len(marks),elapsed_minutes=round((time.monotonic()-a.start)/60,2),production_ready=False,test_consumed=False))
    n=0
    try:
      for m in marks:
        guard(a);z=rd(m);u=z['fp']['uf'];c=z['fp']['comp'];p=dest/u/(c+'.json')
        gp=a.gsource/'private'/'month'/u/c/'done.json'
        old=rd(gp) if gp.exists() else None
        if old:need(z['fp']['v5g']==h(gp),'audit G marker changed')
        verify(z['files'])
        if old:verify(old['files'])
        files=[x[0] for x in z['files'] if Path(x[0]).stem in z['rows']]
        if old:files.extend(x[0] for x in old['files'] if Path(x[0]).name in ('AM.parquet','PA0604.parquet'))
        fp=digest([h(m),h(gp) if old else None,[st(x) for x in files]])
        if p.exists():
            need(rd(p)['fp']==fp,'audit checkpoint changed');n+=1;continue
        expected=sum(z['rows'].values())+(old['n_am']+old['n_pa'] if old else 0)
        if files:
            x=db.execute(f"""SELECT count(*),count(DISTINCT (source_file,source_row)),count(DISTINCT row_id),
                 count(*) FILTER(WHERE pid_base IS NULL OR pid_experimental IS NULL
                   OR (classe_base IN ('ORIGINAL','C') AND (pid_base<>pid_experimental OR classe_base<>classe_experimental))
                   OR (classe_base IN ('ORIGINAL','C') AND NOT starts_with(pid_base,'R_'))
                   OR (classe_base='U' AND NOT starts_with(pid_base,'U_'))
                   OR (classe_base='S' AND NOT starts_with(pid_base,'S_'))
                   OR (sub='PA' AND procgrp NOT IN ('0604','0304'))) FROM {pq(files)}""").fetchone()
        else:x=(0,0,0,0)
        need(x[:3]==(expected,expected,expected) and x[3]==0,'ledger audit conservation / overlap / class')
        atomic(p,dict(uf=u,comp=c,rows=expected,files=len(files),overlap=0,invalid=0,status='OK',fp=fp));n+=1
        if n%60==0:report('AUDIT_RUNNING',n);log('V5H_AUDIT',n,len(marks))
      report('AUDIT_COMPLETE',n)
    except (f.Stop,KeyboardInterrupt):report('AUDIT_BUDGET_STOP',n);raise
    except Exception:report('AUDIT_FAILED',n);raise
    finally:db.close()
def contract(a):
    atomic(a.output/'contrato_pid.json',dict(version='V5H',scope=SCOPE,
      v5g_reuse='AM and PA0604 2025–26 stay in V5G immutable output; union disjoint by sub/procgrp/competencia',
      row_files='private/month/UF/YYYYMM/{AQ,AR,PA0304,PA0604}.parquet, only new scopes; source_file+source_row; V5G ID namespace',
      quality='annual + 2015–26 use V5G quality/UF_YYYY or UF_HIST; 2024–26 use V5H quality/UF_RECENT; join pid_base ADMIN or pid_experimental EXP with ADMIN fallback only when EXP row absent',
      oncology='AQ/AR ORIGINAL/C/U only. PA0304 exact authorization + competence + gestor + compatible sex + complete APAC context, with AQ/AR 0304 corroboration. No oncology ML.',
      historical_pa='PA0604 exact original/C, or unanimous existing AM S/M/G; no new M/G. No transfer of DEV probability to PA.',
      missing_source='NO_SOURCE is not zero; original source inventory pinned. Oncology PCDT map may be OUTRO; report CID3 separately.',
      quality_axes='Observed IQ only; PA records not evidence; no individual probability; overlapping diagnostic flags.',
      windows='Annual report includes new scope only; window reports combine disjoint V5G and V5H cohorts 2025/26 for HIST, 2024–26 for RECENT.',
      independent_test_required=True,test_consumed=False,production_ready=False,production_assignments=0))
def pack(a):
    names=('status.json','manifest.json','contrato_pid.json','inventario_pa.tsv','competencias.tsv','persistencia.tsv','uf_ano.tsv','pcdt_ano.tsv','cid3_ano.tsv','iq_uf_ano.tsv','iq_pcdt_ano.tsv','iq_cid3_ano.tsv','janela_uf_ano.tsv','janela_pcdt_ano.tsv','janela_cid3_ano.tsv','quality_returned.tsv','audit_status.json','auditoria_ledgers.tsv')
    fs=[a.output/n for n in names if (a.output/n).is_file()];need(fs,'no reports');tmp=a.archive.with_suffix('.tmp')
    def write(material):
        with tarfile.open(tmp,'w:gz') as t:
            for p in material:need(not p.is_symlink(),'report symlink');t.add(p,arcname=p.name,recursive=False)
    write(fs)
    if tmp.stat().st_size>10*1024**2:
        keep=[]
        for p in fs:
            if p.name.endswith(('pcdt_ano.tsv','cid3_ano.tsv')):
                with p.open() as inf:
                    rr=csv.DictReader(inf,delimiter='\t');z=a.output/('recente_'+p.name)
                    tsv(z,[r for r in rr if r.get('ano','')>='2024'],rr.fieldnames);keep.append(z)
            else:keep.append(p)
        atomic(a.output/'exportacao.json',dict(scope='RECENT_DETAIL_FULL_UF_ANO',full_reports_local=True));keep.append(a.output/'exportacao.json');write(keep)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)
def selftest(a):
    # Real DuckDB unit fixture, includes historical and recent scopes, conflict, no-source and replay.
    db=con(a);make_map(db,{'M059':'012_ARU','C500':'OUTRO'})
    root=private(a.output/'fixture');inv=defaultdict(list)
    for c in ('202401','202402','202501'):
        for s in SUBS:
            p=root/f'{s}_{c}.parquet'
            if s=='AM':vals=f"('123456789123456','123','{c}','520001','M059','0604010001','F','65')"
            elif s=='AQ':vals=f"('234567891234567','456','{c}','520001','C500','0304010001','M','60'),('','456','{c}','520001','C500','0304010001','M','60'),('','666','{c}','520001','C500','0304010001','M','60')"
            else:vals=f"('234567891234567','456','{c}','520001','C500','0304010001','M','60')"
            copy(db,p,f'SELECT * FROM (VALUES {vals}) t(ap_cnspcn,ap_autoriz,ap_cmp,ap_gestao,ap_cidpri,ap_pripal,ap_sexo,ap_coidade)')
            inv[s,'GO',c]=[st(p)]
        p=root/f'PA_{c}.parquet'
        vals=f"('123','{c}','520001','M059','0604010001','F','65','P'),('456','{c}','520001','C500','0304010001','M','60','S'),('456','{c}','520001','C500','0304010001','F','60','S'),('123','{c}','520001','C500','0304010001','F','65','P'),('456','{c}','520001','C500','0304010001','M','60','B')"
        copy(db,p,f'SELECT * FROM (VALUES {vals}) t(pa_autoriz,pa_cmp,pa_gestao,pa_cidpri,pa_proc_id,pa_sexo,pa_idade,pa_docorig)')
        inv['PA','GO',c]=[st(p)]
    z=month(a,db,inv,'GO','202401',root,fixture=True)
    need(z['rows']=={'AQ':3,'AR':1,'PA0304':4,'PA0604':1},'historical scope')
    need(sum(r['recuperaveis_c'] for r in z['counts'])==3,'exact C and veto')
    need(sum(r['candidatos_m']+r['candidatos_g'] for r in z['counts'])==0,'no new ML')
    z2=month(a,db,inv,'GO','202402',root,fixture=True)
    z3=month(a,db,inv,'GO','202501',root,fixture=True);need('PA0604' not in z3['rows'],'no duplicate recent PA')
    need(month(a,db,inv,'GO','202401',root,fixture=True)==z,'checkpoint replay')
    # Build fixture as if old G input; use all APAC evidence including AM, as in production.
    gm=private(a.output/'mockg')
    for c in ('202401','202402'):
        ga=argparse.Namespace(output=gm)
        g.month(ga,db,scope_g(inv),'GO',c,root,fixture=True)
    g.bundle(argparse.Namespace(output=gm),db,'GO','2024')
    gp=gm/'bundles'/'GO_2024'
    qual=private(a.output/'mockquality')
    p=g.compute_iq(db,qual,[gp])
    bundle(a,db,'GO','2024');hp=a.output/'bundles'/'GO_2024'
    pr,rs=prof_counts(hp,gp)
    out=qroll(db,pr,p,rs,'GO','2024','UF_ANO')
    # Includes existing G AM and new AQ/AR, PA 0304 + 0604, no duplication.
    need(sum(r['registros'] for r in out)==20,'combined denominator')
    need(sum(r['iq_admin_obs95'] for r in out)>=10,'IQ observed')
    need(db.execute(f"SELECT count(*) FROM {pq([p])} WHERE p_vinculo IS NOT NULL").fetchone()[0]==0,'no probability')
    # Exercise production-lineage path and second-pass audit using synthetic G markers.
    ah=argparse.Namespace(**vars(a));ah.output=private(a.output/'audit_fixture');ah.gsource=gm
    za=month(ah,db,inv,'GO','202401',root)
    zb=month(ah,db,inv,'GO','202402',root)
    atomic(ah.output/'status.json',dict(status='V5H_COMPLETE',months_done=2,months_planned=2))
    audit(ah);need(rd(ah.output/'audit_status.json')['status']=='AUDIT_COMPLETE','post audit')
    audit(ah);need(rd(ah.output/'audit_status.json')['completed']==2,'audit replay')
    report_source(a,inv);contract(a);a.archive=a.output/'fixture.tar.gz';pack(a)
    with tarfile.open(a.archive) as t:need(not any(n.endswith('.parquet') or '/' in n for n in t.getnames()),'aggregate-only export')
    db.close();log('SELFTEST_OK V5H: historical/recent scopes, exact oncology join, conflict veto, conservation, IQ reuse, replay')
def main():
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('source','iq','audit','self-test','pack'));p.add_argument('--output',type=Path,required=True)
    p.add_argument('--mapping',type=Path,default=Path(__file__).with_name('pcdt_cid_20260704.json'));p.add_argument('--archive',type=Path)
    p.add_argument('--run-id',default='manual');p.add_argument('--remote',default='/var/tmp/erlen_v5h_bureta_ferre')
    p.add_argument('--gsource',type=Path,default=G_SOURCE);p.add_argument('--giq',type=Path,default=G_IQ)
    p.add_argument('--budget-min',type=int,default=720);p.add_argument('--memory',default='14GB');p.add_argument('--threads',type=int,default=3);p.add_argument('--max-rss-gib',type=int,default=24)
    a=p.parse_args();a.output=private(a.output);private(a.output/'private');a.start=time.monotonic();a.progress={}
    need(h(g.__file__)==G_PIN and h(f.__file__)==g.F_PIN,'dependencies pin')
    if a.mode=='pack':pack(a);return
    if a.mode=='self-test':selftest(a);return
    if a.mode=='audit':
        need(os.uname().nodename.split('.')[0]=='bureta','audit host');audit(a);return
    need((os.uname().nodename.split('.')[0],a.mode) in (('bureta','source'),('pipeta','iq')),'host assignment')
    need(h(a.mapping)==MAP_SHA,'PCDT map pin');status(a,'V5H_RUNNING',stage='PREFLIGHT');contract(a)
    try:
        if a.mode=='source':source(a)
        else:iq(a)
    except (f.Stop,KeyboardInterrupt) as e:status(a,'V5H_BUDGET_STOP',reason=str(e));raise SystemExit(75)
    except Exception as e:status(a,'V5H_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
