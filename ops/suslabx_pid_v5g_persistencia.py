#!/usr/bin/env python3
"""V5G private experimental national identity ledger + corrected structural IQ.
AM 2008–26, PA 0604 2025–26. Never modifies raw or productive data.
V5F source manifests and counts are reconciled; V5E suggestions are separated.
"""
import os
os.umask(0o077)
import argparse,csv,hashlib,json,re,shutil,subprocess,tarfile,time
from pathlib import Path
from collections import defaultdict
import suslabx_pid_v5f_nacional as f
from suslabx_pid_v5f_nacional import (need,log,q,col,pq,h,st,verify,rd,atomic,bind,tsv,query,run,copy,private,status,guard,con,
    UF,SUBS,MONTHS,MAP_SHA,REF_PREFIX,absent,valid,pcode,auth_ok,sx,age,cid,table,make_map,profile_sql,iq_sql,rollup,SSH,SCP,ROOT,A5,E5)
V5F=Path('/var/tmp/erlen_v5f_bureta_ferre')
F_PIN='0b050219323b3e48514df752b56946aa4dad2b868615bba0ccba11865e08db83'
AP=('ap_cnspcn','ap_autoriz','ap_cmp','ap_gestao','ap_cidpri','ap_pripal','ap_sexo','ap_coidade','ap_idade')
PA=('pa_autoriz','pa_cmp','pa_gestao','pa_cidpri','pa_proc_id','pa_sexo','pa_idade','pa_docorig')
CV=('registros','originais','recuperaveis_c','episodios_s','isolados_u','nao_resolvidos','candidatos_m','candidatos_g','cand_vetados','cnspcn_ausentes','outros_formatos','chaves_avaliadas','conflitos','sexo_informado','idade_informada')
IQV=('registros','originais','recuperaveis_c','episodios_s','isolados_u','nao_resolvidos','candidatos_m','candidatos_g','iq_admin_avaliado','iq_admin_obs95','iq_admin_conflito','iq_exp_avaliado','iq_exp_obs95','iq_exp_conflito')
# V5F's age alias was wrong. Explicit agreement if both columns are present.
def ap_age():
    a=age('ap_coidade');b=age('ap_idade')
    return f'CASE WHEN ({a}) IS NOT NULL AND ({b}) IS NOT NULL AND ({a})<>({b}) THEN NULL ELSE coalesce(({a}),({b})) END'
def project(db,fs,fields,required,root):
    out=[]
    for p,_,_ in fs:
        cs={x[0].lower() for x in db.execute('DESCRIBE SELECT * FROM '+pq([p])).fetchall()}
        need(set(required)<=cs,'missing required schema: '+str(Path(p).name))
        source=f"read_parquet({q(p)},hive_partitioning=false,file_row_number=true)"
        path=str(Path(p).relative_to(root))
        out.append('SELECT '+','.join(('trim(cast('+col(k)+' AS VARCHAR))' if k in cs else 'NULL::VARCHAR')+' AS '+col(k) for k in fields)+
                   ','+q(path)+' source_file,file_row_number::BIGINT source_row FROM '+source)
    return ' UNION ALL '.join(out)
def preflight(a,db,inv):
    rs=[]
    # Test real files before the expensive census. No sample rows are exported.
    for s in SUBS:
        for uf in sorted(UF):
            opts=sorted((c,fs) for (sub,u,c),fs in inv.items() if sub==s and u==uf and fs and c>='202401')
            if not opts:continue
            c,fs=opts[-1];p=fs[0][0];cs={k[0].lower() for k in db.execute('DESCRIBE SELECT * FROM '+pq([p])).fetchall()}
            expr=[('trim(cast('+col(k)+' AS VARCHAR))' if k in cs else 'NULL::VARCHAR')+' '+col(k) for k in ('ap_coidade','ap_idade')]
            z=db.execute(f"SELECT count(*),count(*) FILTER(WHERE {ap_age()} IS NOT NULL) FROM (SELECT {','.join(expr)} FROM {pq([p])} LIMIT 10000)").fetchone()
            rs.append(dict(uf=uf,sub=s,competencia=c,ap_coidade='ap_coidade' in cs,ap_idade='ap_idade' in cs,amostra=z[0],idade_valida=z[1]))
    tsv(a.output/'schema_idade.tsv',rs)
    need(any(z['sub']=='AM' and z['idade_valida']>0 for z in rs),'APAC age unavailable; stop before census')
    log('AGE_PREFLIGHT',len(rs),sum(z['idade_valida'] for z in rs))
def v5e_meta(uf,c,fs):
    if uf not in ('SP','GO') or not fs:return None
    b=A5/'private'/'base'/uf/c/'rows.parquet';bm=b.parent/'done.json'
    d=E5/'private'/'partitions'/uf/c/'delta.parquet';dm=d.parent/'done.json'
    need(all(p.is_file() for p in (b,bm,d,dm)),'V5E missing GO/SP '+uf+'/'+c)
    x=rd(bm);y=rd(dm)
    need(sorted(x['fingerprint']['sources'])==sorted(fs),'V5A source mismatch')
    verify(x['files']);verify(y['files'])
    need(st(b)==y['fingerprint']['base'] and h(bm)==y['fingerprint']['base_marker'],'V5E base lineage')
    need(st(d) in y['files'],'V5E delta lineage')
    return dict(base=str(b),delta=str(d),base_marker=h(bm),delta_marker=h(dm))
def marker_v5f(uf,c,fs):
    p=V5F/'private'/'month'/uf/c/'done.json';need(p.is_file(),'V5F checkpoint missing')
    z=rd(p);need(z['fp']['sources']==fs and z['fp']['code']==F_PIN,'V5F source mismatch')
    return p,z
def count_g(src):
    return f"""SELECT sub,comp,pcdt,cid3,procgrp,count(*)::BIGINT registros,
      count(*) FILTER(WHERE classe_base='ORIGINAL')::BIGINT originais,
      count(*) FILTER(WHERE classe_base='C')::BIGINT recuperaveis_c,
      count(*) FILTER(WHERE classe_base='S')::BIGINT episodios_s,
      count(*) FILTER(WHERE classe_base='U')::BIGINT isolados_u,
      count(*) FILTER(WHERE classe_base IN ('S','U'))::BIGINT nao_resolvidos,
      count(*) FILTER(WHERE classe_exp='M')::BIGINT candidatos_m,
      count(*) FILTER(WHERE classe_exp='G')::BIGINT candidatos_g,
      count(*) FILTER(WHERE status_exp='VETO_V5G')::BIGINT cand_vetados,
      count(*) FILTER(WHERE missing_raw)::BIGINT cnspcn_ausentes,
      count(*) FILTER(WHERE invalid_raw)::BIGINT outros_formatos,
      count(*) FILTER(WHERE key_eval)::BIGINT chaves_avaliadas,
      count(*) FILTER(WHERE key_eval AND conflict)::BIGINT conflitos,
      count(*) FILTER(WHERE sx>0)::BIGINT sexo_informado,
      count(*) FILTER(WHERE age IS NOT NULL AND cmp=comp)::BIGINT idade_informada
      FROM {src} GROUP BY ALL"""
def baseline_projection(src):
    return f"SELECT *,classe_base classe,CASE WHEN classe_base IN ('ORIGINAL','C') THEN pid_base END ref FROM {src}"
def cand_projection(src):
    return f"SELECT *,classe_exp classe,pid_exp ref FROM {src} WHERE classe_exp IN ('M','G')"
def ledger_sql(src,uf):
    return f"""SELECT {q(uf)} uf,comp competencia,sub,source_file,source_row,row_id,pcdt,procgrp,
       pid_base,classe_base,pid_exp pid_experimental,classe_exp classe_experimental,status_exp,
       key_eval chave_avaliada,conflict conflito_chave,missing_raw cnspcn_ausente,invalid_raw formato_outro,
       q05 q_vpp_dev05,q20 q_vpp_dev20
       FROM {src}"""
def check_count(db,src,p):
    n,nd,nr,nb,ne,bad=db.execute(f"""SELECT count(*),count(DISTINCT (source_file,source_row)),count(DISTINCT row_id),
        count(pid_base),count(pid_experimental),count(*) FILTER(WHERE classe_base IN ('ORIGINAL','C') AND (pid_experimental<>pid_base OR classe_experimental<>classe_base))
        FROM {pq([p])}""").fetchone()
    expected=db.execute(f'SELECT count(*) FROM {src}').fetchone()[0]
    need(n==nd==nr==nb==ne==expected and bad==0,'row-ledger conservation')
    return n
def reconcile(rs,old):
    # compare same physical scope; age deliberately changed; S and U combined.
    fields=('registros','originais','recuperaveis_c','nao_resolvidos','cnspcn_ausentes','outros_formatos','chaves_avaliadas','conflitos')
    keys=('sub','pcdt','cid3','procgrp')
    orig=[r for r in old['counts'] if r['sub']!='PA' or r['procgrp']=='0604']
    need(rollup(rs,keys,fields)==rollup(orig,keys,fields),'V5F aggregate disagreement')
def month(a,db,inv,uf,c,root,fixture=False):
    folder=private(a.output/'private'/'month'/uf/c);mark=folder/'done.json'
    fs={s:sorted(inv.get((s,uf,c),[])) for s in SUBS+('PA',)}
    oldp,old=(None,None) if fixture else marker_v5f(uf,c,fs)
    em=None if fixture else v5e_meta(uf,c,fs['AM'])
    fp=dict(code=h(__file__),map=MAP_SHA,uf=uf,comp=c,sources=fs,v5f=h(oldp) if oldp else None,v5e=em)
    if mark.exists():
        z=rd(mark);need(z['fp']==fp,'checkpoint mismatch');verify(z['files']);return z
    verify([x for fs0 in fs.values() for x in fs0])
    complete=all(fs[s] for s in SUBS)
    ap=[]
    for s in SUBS:
        if not fs[s]:continue
        p=project(db,fs[s],AP,('ap_cnspcn',),root)
        ap.append(f"""SELECT {q(s)} sub,{q(c)} comp,ap_cmp cmp,ap_autoriz auth,
          CASE WHEN regexp_full_match(ap_gestao,'[0-9]{{6,7}}') THEN left(ap_gestao,2) END gestor,
          ap_cnspcn raw,{cid('ap_cidpri')} cid,{pcode('ap_pripal')} procgrp,{sx('ap_sexo')} sx,{ap_age()} age,
          source_file,source_row,sha256(CASE WHEN {q(s)}='AM' THEN 'am:row:v5a:' ELSE {q(s.lower()+':row:v5g:')} END||source_file||':'||source_row::VARCHAR) row_id
          FROM ({p})""")
    if ap:table(db,'ap0',' UNION ALL '.join(ap))
    else:run(db,'CREATE OR REPLACE TEMP TABLE ap0(sub VARCHAR,comp VARCHAR,cmp VARCHAR,auth VARCHAR,gestor VARCHAR,raw VARCHAR,cid VARCHAR,procgrp VARCHAR,sx INTEGER,age INTEGER,source_file VARCHAR,source_row BIGINT,row_id VARCHAR)')
    table(db,'ap1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
       {absent('raw')} missing_raw,{valid('raw')} valid_raw,
       CASE WHEN {valid('raw')} THEN 'R_'||sha256({q(REF_PREFIX)}||raw) END own_ref,
       coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp,false) key_ok FROM ap0 a LEFT JOIN pcdts m USING(cid)""")
    table(db,'keys',"""SELECT gestor,auth,cmp,count(DISTINCT raw) FILTER(WHERE NOT missing_raw) nraw,min(own_ref) own_ref,
       bit_or(sx) sm,count(*) FILTER(WHERE sub='AM') n_am,count(*) FILTER(WHERE sub='AM' AND procgrp='0604') a0604
       FROM ap1 WHERE key_ok GROUP BY ALL""")
    table(db,'base0',f"""SELECT a.*,coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
       coalesce(k.nraw>1 OR k.sm=3,false) conflict,(NOT a.missing_raw AND NOT a.valid_raw) invalid_raw,
       CASE WHEN a.valid_raw THEN 'ORIGINAL'
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN 'C'
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=0 AND k.sm<>3 AND a.sub='AM' AND k.n_am>1 THEN 'S' ELSE 'U' END classe0,
       CASE WHEN a.valid_raw THEN a.own_ref
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 THEN k.own_ref
            WHEN {str(complete).lower()} AND a.missing_raw AND a.key_ok AND k.nraw=0 AND k.sm<>3 AND a.sub='AM' AND k.n_am>1
             THEN 'S_'||sha256('v5a:episodio:'||a.gestor||':'||a.auth||':'||a.cmp) ELSE 'U_'||a.row_id END pid0
       FROM ap1 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp""")
    # Verify the original V5A AM hashes and physical lineage before carrying V5E candidates.
    if em:
        run(db,'CREATE OR REPLACE TEMP VIEW prev AS SELECT * FROM '+pq([em['base']]))
        run(db,'CREATE OR REPLACE TEMP VIEW delta AS SELECT * FROM '+pq([em['delta']]))
        n=db.execute("SELECT count(*) FROM base0 WHERE sub='AM'").fetchone()[0]
        need(db.execute('SELECT count(*),count(DISTINCT row_id) FROM prev').fetchone()==(n,n),'V5A base coverage')
        need(db.execute("SELECT count(*) FROM (SELECT * FROM base0 WHERE sub='AM') a LEFT JOIN prev b USING(row_id) WHERE b.row_id IS NULL OR a.source_file<>b.source_file OR a.source_row<>b.source_row OR (a.classe0='ORIGINAL' AND (b.classe_base<>'ORIGINAL' OR a.pid0<>b.pid_base))").fetchone()[0]==0,'V5A row key/original mismatch')
        need(db.execute('SELECT count(*)=count(DISTINCT row_id) FROM delta').fetchone()[0],'V5E duplicate row')
        need(db.execute('SELECT count(*) FROM delta ANTI JOIN prev USING(row_id)').fetchone()[0]==0,'V5E orphan row')
        table(db,'withold',"""SELECT a.*,b.classe_base oldclasse,b.pid_base oldpid,d.classe_sombra candclasse,d.pid_sombra candpid,
             d.status_modelo candstatus,d.q_vpp_dev05 q05_in,d.q_vpp_dev20 q20_in
             FROM base0 a LEFT JOIN prev b ON a.sub='AM' AND a.row_id=b.row_id LEFT JOIN delta d ON b.row_id=d.row_id""")
    else:
        table(db,'withold',"SELECT *,NULL::VARCHAR oldclasse,NULL::VARCHAR oldpid,NULL::VARCHAR candclasse,NULL::VARCHAR candpid,NULL::VARCHAR candstatus,NULL::DOUBLE q05_in,NULL::DOUBLE q20_in FROM base0")
    # Preserve old S/U only where still compatible; never replace an original with a model.
    table(db,'assigned0',"""SELECT *,CASE WHEN classe0 IN ('ORIGINAL','C') THEN classe0
            WHEN oldclasse='U' THEN 'U' WHEN oldclasse='S' AND classe0='S' AND oldpid=pid0 THEN 'S' ELSE classe0 END classe_base,
       CASE WHEN classe0 IN ('ORIGINAL','C') THEN pid0 WHEN oldclasse='U' THEN oldpid
            WHEN oldclasse='S' AND classe0='S' AND oldpid=pid0 THEN oldpid ELSE pid0 END pid_base,
       coalesce(sub='AM' AND classe0 IN ('S','U') AND missing_raw AND key_eval AND NOT conflict
             AND candclasse IN ('M','G') AND candpid IS NOT NULL
             AND ((candclasse='M' AND candstatus='M_EXPERIMENTAL' AND starts_with(candpid,'R_'))
               OR (candclasse='G' AND candstatus='G_EXPERIMENTAL' AND starts_with(candpid,'G_'))),false) cand_ok
       FROM withold""")
    # A candidate cannot split an exact AM administrative episode: require
    # unanimous, non-null model decisions for all its AM records.
    table(db,'candidate_vote',"""SELECT gestor,auth,cmp,bool_and(cand_ok) todos,
        count(DISTINCT candpid) n_pid,count(DISTINCT candclasse) n_tipo
        FROM assigned0 WHERE sub='AM' AND key_ok GROUP BY ALL""")
    table(db,'checked_cand',"""SELECT a.* EXCLUDE(cand_ok),
        coalesce(a.cand_ok AND v.todos AND v.n_pid=1 AND v.n_tipo=1,false) cand_ok
        FROM assigned0 a LEFT JOIN candidate_vote v ON a.sub='AM' AND a.key_ok AND a.gestor=v.gestor AND a.auth=v.auth AND a.cmp=v.cmp""")
    table(db,'assigned',"""SELECT *,CASE WHEN cand_ok THEN candclasse ELSE classe_base END classe_exp,
         CASE WHEN cand_ok THEN candpid ELSE pid_base END pid_exp,
         CASE WHEN cand_ok THEN 'V5E_CANDIDATO' WHEN candclasse IN ('M','G') THEN 'VETO_V5G'
              WHEN classe_base IN ('ORIGINAL','C') THEN 'ADMIN_CQ_PENDENTE' ELSE coalesce(candstatus,'SEM_VINCULO') END status_exp,
         CASE WHEN cand_ok AND candclasse='M' THEN q05_in END q05,CASE WHEN cand_ok AND candclasse='M' THEN q20_in END q20
         FROM checked_cand""")
    # Strict unanimous AM candidate/episode for PA propagation, no mixture with raw ref.
    table(db,'amvote',"""SELECT gestor,auth,cmp,count(*) n,
       count(DISTINCT pid_base) n_base,min(pid_base) p_base,bool_and(classe_base='S') all_s,
       count(DISTINCT pid_exp) n_exp,min(pid_exp) p_exp,min(classe_exp) t_exp,
       bool_and(classe_exp IN ('M','G')) all_cand,count(DISTINCT classe_exp) n_type,
       min(q05) FILTER(WHERE q05 IS NOT NULL) q05_min,min(q20) FILTER(WHERE q20 IS NOT NULL) q20_min,
       count(q05) q05_n,count(q20) q20_n
       FROM assigned WHERE sub='AM' AND key_ok GROUP BY ALL""")
    pa_exists=bool(fs['PA'] and c>='202501')
    if pa_exists:
        p=project(db,fs['PA'],PA,('pa_proc_id','pa_autoriz','pa_gestao','pa_cmp','pa_docorig'),root)
        table(db,'pa0',f"""SELECT 'PA' sub,{q(c)} comp,pa_cmp cmp,pa_autoriz auth,
          CASE WHEN regexp_full_match(pa_gestao,'[0-9]{{6,7}}') THEN left(pa_gestao,2) END gestor,
          pa_docorig doc,{cid('pa_cidpri')} cid,{pcode('pa_proc_id')} procgrp,{sx('pa_sexo')} sx,{age('pa_idade')} age,
          source_file,source_row,sha256('pa:row:v5g:'||source_file||':'||source_row::VARCHAR) row_id
          FROM ({p}) WHERE {pcode('pa_proc_id')}='0604'""")
        table(db,'pa1',f"""SELECT a.*,coalesce(m.pcdt,'OUTRO') pcdt,coalesce(nullif(left(a.cid,3),''),'SEM_CID') cid3,
          coalesce(({auth_ok()}) AND gestor={q(UF[uf])} AND cmp=comp AND doc IN ('P','S'),false) key_ok
          FROM pa0 a LEFT JOIN pcdts m USING(cid)""")
        table(db,'pa2',f"""SELECT a.*,false missing_raw,false invalid_raw,
          coalesce(a.key_ok AND {str(complete).lower()},false) key_eval,
          coalesce(k.nraw>1 OR k.sm=3 OR (a.sx>0 AND k.sm>0 AND a.sx<>k.sm),false) conflict,
          coalesce({str(complete).lower()} AND a.key_ok AND k.nraw=1 AND k.own_ref IS NOT NULL AND k.sm<>3 AND
              (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND k.a0604>0,false) c_ok,
          coalesce({str(complete).lower()} AND a.key_ok AND k.nraw=0 AND k.sm<>3 AND
              (a.sx=0 OR k.sm=0 OR a.sx=k.sm) AND k.a0604>0,false) unlinked_key,
          k.own_ref,v.n_base,v.p_base,v.all_s,v.n_exp,v.p_exp,v.t_exp,v.all_cand,v.n_type,
          v.n,v.q05_min,v.q20_min,v.q05_n,v.q20_n
          FROM pa1 a LEFT JOIN keys k ON a.key_ok AND a.gestor=k.gestor AND a.auth=k.auth AND a.cmp=k.cmp
          LEFT JOIN amvote v ON a.key_ok AND a.gestor=v.gestor AND a.auth=v.auth AND a.cmp=v.cmp""")
        table(db,'pa3',"""SELECT *,CASE WHEN c_ok THEN 'C' WHEN unlinked_key AND all_s AND n_base=1 THEN 'S' ELSE 'U' END classe_base,
          CASE WHEN c_ok THEN own_ref WHEN unlinked_key AND all_s AND n_base=1 THEN p_base ELSE 'U_'||row_id END pid_base,
          coalesce(unlinked_key AND all_cand AND n_exp=1 AND n_type=1,false) cand_ok FROM pa2""")
        table(db,'pa_assigned',"""SELECT *,CASE WHEN cand_ok THEN t_exp ELSE classe_base END classe_exp,
          CASE WHEN cand_ok THEN p_exp ELSE pid_base END pid_exp,
          CASE WHEN cand_ok THEN 'V5E_AM_UNANIME' WHEN c_ok THEN 'ADMIN_CQ_PENDENTE' ELSE 'SEM_VINCULO' END status_exp,
          NULL::DOUBLE q05,NULL::DOUBLE q20 FROM pa3""")
        need(db.execute('SELECT count(*) FROM pa0').fetchone()[0]==db.execute('SELECT count(*) FROM pa_assigned').fetchone()[0],'PA source rows')
    # APAC count reconciliation includes AQ/AR for conflict/temporal context; persist AM/PA only.
    rs=query(db,count_g('assigned'))
    if pa_exists:rs+=query(db,count_g('pa_assigned'))
    need(db.execute('SELECT count(*) FROM ap0').fetchone()[0]==sum(r['registros'] for r in rs if r['sub']!='PA'),'APAC source rows')
    if old:reconcile(rs,old)
    artifacts=[];n_am=n_pa=0
    if fs['AM']:
        p=folder/'AM.parquet';copy(db,p,ledger_sql("(SELECT * FROM assigned WHERE sub='AM')",uf));n_am=check_count(db,"(SELECT * FROM assigned WHERE sub='AM')",p);artifacts.append(p)
    if pa_exists:
        p=folder/'PA0604.parquet';copy(db,p,ledger_sql('pa_assigned',uf));n_pa=check_count(db,'pa_assigned',p);artifacts.append(p)
    # Compact profiles, without source IDs/authorization/raw CNS, remain private.
    admins=profile_sql('('+baseline_projection('assigned')+')',c)
    cands=profile_sql('('+cand_projection('assigned')+')',c)
    if pa_exists:
        admins+=' UNION ALL '+profile_sql('('+baseline_projection('pa_assigned')+')',c)
        cands+=' UNION ALL '+profile_sql('('+cand_projection('pa_assigned')+')',c)
    adm=folder/'admin.parquet';cand=folder/'cand.parquet';copy(db,adm,admins);copy(db,cand,cands);artifacts.extend([adm,cand])
    n0=db.execute('SELECT coalesce(sum(n),0) FROM '+pq([adm])).fetchone()[0]
    n1=db.execute('SELECT coalesce(sum(n),0) FROM '+pq([cand])).fetchone()[0]
    need(n0==sum(r['originais']+r['recuperaveis_c'] for r in rs) and n1==sum(r['candidatos_m']+r['candidatos_g'] for r in rs),'profile conservation')
    for r in rs:r['uf']=uf;r['ano']=c[:4]
    verify([x for z in fs.values() for x in z])
    z=dict(fp=fp,files=[st(p) for p in artifacts],counts=rs,n_am=n_am,n_pa=n_pa)
    atomic(mark,z);log('V5G_MONTH',uf,c,n_am,n_pa,sum(r['idade_informada'] for r in rs if r['sub']!='PA'),n1);return z

def report_source(a,inv):
    rs=[];m=[];paths=[]
    for p in sorted((a.output/'private'/'month').glob('*/*/done.json')):
        z=rd(p);rs+=z['counts'];u=z['fp']['uf'];c=z['fp']['comp'];m.append((u,c))
        for path,n,t in z['files']:
            if Path(path).name in ('AM.parquet','PA0604.parquet'):
                paths.append(dict(uf=u,comp=c,sub='AM' if Path(path).name=='AM.parquet' else 'PA0604',rows=z['n_am'] if Path(path).name=='AM.parquet' else z['n_pa'],bytes=n))
    done=set(m);tsv(a.output/'competencias.tsv',[dict(uf=u,comp=c,sub=s,status='DONE' if (u,c) in done and inv.get((s,u,c)) else 'PENDING' if inv.get((s,u,c)) else 'NO_SOURCE') for u in UF for c in MONTHS for s in SUBS+(('PA',) if c>='202501' else ())])
    tsv(a.output/'persistencia.tsv',paths)
    scope=[r for r in rs if r['sub'] in ('AM','PA')]
    def add(z):
        n=z['registros'];z['pct_admin']=100*(z['originais']+z['recuperaveis_c'])/n if n else None
        z['pct_experimental']=100*(z['originais']+z['recuperaveis_c']+z['candidatos_m']+z['candidatos_g'])/n if n else None
        z['p95_homologado']=0;return z
    tsv(a.output/'uf_ano.tsv',[add(z) for z in rollup(scope,['uf','ano','sub','procgrp'],CV)])
    tsv(a.output/'pcdt_ano.tsv',[add(z) for z in rollup(scope,['uf','ano','sub','pcdt','procgrp'],CV)])
    tsv(a.output/'idade_uf_ano.tsv',rollup(rs,['uf','ano','sub'],['registros','idade_informada']))
    return len(done),sum(r['registros'] for r in scope if r['sub']=='AM'),sum(r['registros'] for r in scope if r['sub']=='PA')
def bundle(a,db,uf,yr):
    key=f'{uf}_{yr}';folder=private(a.output/'bundles'/key);ready=a.output/'ready'/f'{key}.json'
    zs=[rd(p) for p in sorted((a.output/'private'/'month'/uf).glob(yr+'*/done.json'))]
    need(zs,'empty ready')
    fp=hashlib.sha256(json.dumps([z['fp'] for z in zs],sort_keys=True).encode()).hexdigest()
    if ready.exists():
        x=rd(ready);need(x['fingerprint']==fp,'ready changed');return
    for name in ('admin.parquet','cand.parquet'):
        fs=[z[0] for x in zs for z in x['files'] if Path(z[0]).name==name]
        copy(db,folder/name,'SELECT * FROM '+pq(fs))
    atomic(folder/'counts.json',dict(counts=[r for z in zs for r in z['counts']]))
    files={p.name:dict(size=p.stat().st_size,sha256=h(p)) for p in (folder/'admin.parquet',folder/'cand.parquet',folder/'counts.json')}
    atomic(ready,dict(key=key,uf=uf,ano=yr,code=h(__file__),fingerprint=fp,files=files));log('V5G_BUNDLE',key,sum(z['size'] for z in files.values()))
def source(a):
    cfg=rd(ROOT/'med_traj_v2_go_sp_20261213/manifest.json')['config'];root=Path(cfg['root']).resolve()
    old=rd(V5F/'manifest.json');need(old['code']==F_PIN and rd(V5F/'status.json')['status']=='V5F_COMPLETE','V5F not complete')
    need(rd(E5/'status.json')['status']=='V5E_COMPLETE','V5E not complete')
    inv=f.inventory(root);ih=hashlib.sha256(json.dumps(sorted((list(k),v) for k,v in inv.items()),sort_keys=True).encode()).hexdigest()
    need(ih==old['inventory_sha'] and old['source']==str(root),'native source snapshot changed')
    bind(a.output/'manifest.json',dict(version='V5G',scope='AM 2008-2026 + PA 0604 2025-2026',code=h(__file__),map=MAP_SHA,v5f=h(V5F/'manifest.json'),v5e=h(E5/'manifest.json'),source=str(root),inventory_sha=ih))
    private(a.output/'ready');private(a.output/'bundles');private(a.output/'quality')
    db=con(a);make_map(db,rd(a.mapping));preflight(a,db,inv)
    years=['2026','2025']+[str(y) for y in range(2024,2007,-1)]
    units=[]
    for y in years:
        for u in sorted(UF,key=lambda u:(u in ('GO','SP'),sum(sum(x[1] for x in inv.get((s,u,c),[])) for c in MONTHS if c.startswith(y) for s in SUBS))):
            cs=[c for c in MONTHS if c.startswith(y) and any(inv.get((s,u,c)) for s in SUBS+(('PA',) if c>='202501' else ()))]
            if cs:units.append((u,y,cs))
    planned=sum(len(z[2]) for z in units);done,am,pa=report_source(a,inv)
    try:
        for u,y,cs in units:
            guard(a)
            for c in cs:
                guard(a);p=a.output/'private'/'month'/u/c/'done.json';was=p.exists()
                z=month(a,db,inv,u,c,root)
                if not was:done+=1;am+=z['n_am'];pa+=z['n_pa']
                status(a,'V5G_RUNNING',stage='PERSISTENCIA_EXPERIMENTAL',uf=u,ano=y,active=c,months_done=done,months_planned=planned,am_rows=am,pa0604_rows=pa)
            bundle(a,db,u,y)
            if len(list((a.output/'ready').glob('*.json')))%20==0:report_source(a,inv)
        done,am,pa=report_source(a,inv);need(done==planned,'monthly complete')
        status(a,'V5G_COMPLETE',stage='SOURCE_COMPLETE',months_done=done,months_planned=planned,am_rows=am,pa0604_rows=pa,production_ready=False,quality_returned_by='pipeta')
    finally:report_source(a,inv);db.close()
# ---------- Quality on pipeta, returned as a versioned cluster sidecar ----------
def remote_state(a):
    need(re.fullmatch(r'/var/tmp/erlen_v5g_bureta_[a-zA-Z0-9_-]+',a.remote) is not None,'remote')
    need(re.fullmatch(r'[0-9]{8}_[0-9]{6}',a.run_id) is not None,'run id')
    cmd=f"find {a.remote}/ready -maxdepth 1 -type f -name '*.json' -printf '%f\\n' 2>/dev/null; echo __STATUS__; cat {a.remote}/status.json 2>/dev/null || true; echo __FIM__; test ! -s \"$HOME/pid_v5g_bureta_{a.run_id}_FIM.txt\" || echo FINISHED"
    r=subprocess.run(SSH+['bureta',cmd],text=True,capture_output=True,timeout=90)
    if r.returncode:raise OSError('SSH source')
    ls,txt=r.stdout.split('__STATUS__',1);txt,fin=txt.split('__FIM__',1)
    keys=sorted({v[:-5] for v in ls.splitlines() if re.fullmatch(r'[A-Z]{2}_20\d{2}\.json',v)},key=lambda k:(-int(k[3:]),k[:2]))
    try:x=json.loads(txt)
    except json.JSONDecodeError:x={}
    if x.get('run_id')!=a.run_id:
        return [],dict(run_id=a.run_id,status='V5G_FAILED') if 'FINISHED' in fin else x
    if 'FINISHED' in fin and x.get('status')=='V5G_RUNNING':x['status']='V5G_FAILED'
    return keys,x
def pull(a,k):
    folder=private(a.output/'private'/'input'/k);ready=folder/'ready.json'
    if ready.exists():
        x=rd(ready);need(x['code']==h(__file__) and all((folder/n).is_file() and (folder/n).stat().st_size==z['size'] for n,z in x['files'].items()),'local bundle mismatch');return x,folder
    t=folder/'ready.incoming';subprocess.run(SCP+[f'bureta:{a.remote}/ready/{k}.json',str(t)],check=True,timeout=90)
    x=rd(t);need(x['key']==k and x['code']==h(__file__) and set(x['files'])=={'admin.parquet','cand.parquet','counts.json'},'unexpected bundle')
    for n,z in x['files'].items():
        guard(a);p=folder/n
        if not(p.exists() and p.stat().st_size==z['size'] and h(p)==z['sha256']):
            need(shutil.disk_usage(folder).free-z['size']>=120*10**9,'input capacity')
            tmp=p.with_suffix('.incoming');subprocess.run(SCP+[f'bureta:{a.remote}/bundles/{k}/{n}',str(tmp)],check=True,timeout=1800)
            need(tmp.stat().st_size==z['size'] and h(tmp)==z['sha256'],'bundle checksum');os.replace(tmp,p)
    os.replace(t,ready);return x,folder
def compute_iq(db,folder,inputs):
    ad=pq([p/'admin.parquet' for p in inputs]);ca=pq([p/'cand.parquet' for p in inputs])
    table(db,'a_iq',iq_sql(ad))
    # Only clusters affected by M/G are recomputed, not a duplicate of the entire baseline.
    table(db,'affected',f'SELECT DISTINCT ref FROM {ca} WHERE sub IN (\'AM\',\'AQ\',\'AR\')')
    merged=f'(SELECT a.* FROM {ad} a SEMI JOIN affected USING(ref) UNION ALL SELECT * FROM {ca})'
    table(db,'e_iq',iq_sql(merged))
    p=folder/'clusters.parquet'
    # Do not export inferred birth intervals back to the source. Quality only.
    cols="ref,n,n_original,n_c,n_key,n_conflict,n_sex,meses,meses_idade,iq_n_dim_obs,q_autorizacao_obs,q_sexo_obs,q_temporal_obs,q_documentacao_obs,iq_pid_radar_obs,iq_pid_geom_obs,iq_pid_min_obs,p_vinculo,p_pureza_cluster,p_fragmentacao,q_clinica_obs,q_discriminacao_obs,iq_pid_radar,iq_pid_geom,iq_pid_min"
    copy(db,p,f"SELECT 'ADMIN' camada,{cols} FROM a_iq UNION ALL SELECT 'EXP' camada,{cols} FROM e_iq")
    need(db.execute(f'SELECT count(*)=count(DISTINCT (camada,ref)) FROM {pq([p])}').fetchone()[0],'quality grain')
    return p
def qroll(db,inputs,uf,yr,scope,rs):
    ad=pq([p/'admin.parquet' for p in inputs]);ca=pq([p/'cand.parquet' for p in inputs])
    # If an EXP cluster exists, its own quality (including NULL) replaces the
    # administrative quality for EXP analyses, never silently coalesces a missing score.
    table(db,'qc0',f"""WITH p AS (SELECT 'ADMIN' lay,* FROM {ad} UNION ALL SELECT 'CAND' lay,* FROM {ca}),
      x AS (SELECT p.*,
       a.iq_n_dim_obs ad_dim,a.iq_pid_radar_obs ad_rad,a.iq_pid_min_obs ad_min,
       coalesce(a.sex_mask=3 OR (a.meses_idade>=2 AND a.b_lo>a.b_hi) OR a.n_conflict>0,false) ad_conf,
       CASE WHEN e.ref IS NOT NULL THEN e.iq_n_dim_obs ELSE a.iq_n_dim_obs END ep_dim,
       CASE WHEN e.ref IS NOT NULL THEN e.iq_pid_radar_obs ELSE a.iq_pid_radar_obs END ep_rad,
       CASE WHEN e.ref IS NOT NULL THEN e.iq_pid_min_obs ELSE a.iq_pid_min_obs END ep_min,
       CASE WHEN e.ref IS NOT NULL THEN coalesce(e.sex_mask=3 OR (e.meses_idade>=2 AND e.b_lo>e.b_hi) OR e.n_conflict>0,false)
            ELSE coalesce(a.sex_mask=3 OR (a.meses_idade>=2 AND a.b_lo>a.b_hi) OR a.n_conflict>0,false) END ep_conf
       FROM p LEFT JOIN a_iq a USING(ref) LEFT JOIN e_iq e USING(ref))
       SELECT sub,pcdt,cid3,procgrp,sum(n) FILTER(WHERE lay='ADMIN')::BIGINT adm,
         sum(n) FILTER(WHERE lay='CAND')::BIGINT cand,
         sum(n) FILTER(WHERE lay='ADMIN' AND ad_dim=4)::BIGINT iq_admin_avaliado,
         sum(n) FILTER(WHERE lay='ADMIN' AND ad_rad>.95 AND ad_min>=.95 AND NOT ad_conf)::BIGINT iq_admin_obs95,
         sum(n) FILTER(WHERE lay='ADMIN' AND ad_conf)::BIGINT iq_admin_conflito,
         sum(n) FILTER(WHERE ep_dim=4)::BIGINT iq_exp_avaliado,
         sum(n) FILTER(WHERE ep_rad>.95 AND ep_min>=.95 AND NOT ep_conf)::BIGINT iq_exp_obs95,
         sum(n) FILTER(WHERE ep_conf)::BIGINT iq_exp_conflito
       FROM x WHERE sub IN ('AM','PA') GROUP BY ALL""")
    k=('sub','pcdt','cid3','procgrp');lookup={tuple(r[t] for t in k):r for r in query(db,'SELECT * FROM qc0')}
    result=[]
    for r in rollup([r for r in rs if r['sub'] in ('AM','PA')],list(k),CV):
        v=lookup.get(tuple(r[t] for t in k),{})
        need(r['originais']+r['recuperaveis_c']==int(v.get('adm') or 0),'IQ admin denominator')
        need(r['candidatos_m']+r['candidatos_g']==int(v.get('cand') or 0),'IQ candidate denominator')
        z=dict(uf=uf,ano=yr,escopo=scope,**r)
        for t in IQV:
            if t.startswith('iq_'):z[t]=int(v.get(t) or 0)
        result.append(z)
    return result
def add_q(z):
    n=z['registros'];z['pct_admin']=100*(z['originais']+z['recuperaveis_c'])/n if n else None
    z['pct_iq_admin_obs95']=100*z['iq_admin_obs95']/n if n else None;z['pct_iq_exp_obs95']=100*z['iq_exp_obs95']/n if n else None
    z['pct_iq_admin_avaliado']=100*z['iq_admin_avaliado']/n if n else None;z['p95_homologado']=0
    z['classe_preliminar']='CANDIDATA_ADMIN_IQ_OBS' if n and z['pct_iq_admin_obs95']>=80 else 'CQ_INSUFICIENTE'
    return z
def make_quality(a,db,key,folders,year=None):
    dest=private(a.output/'private'/'quality'/key);mark=dest/'done.json'
    fp=dict(code=h(__file__),inputs=[h(p/'ready.json') for p in folders])
    if mark.exists():
        z=rd(mark);need(z['fp']==fp,'quality manifest mismatch');verify([z['artifact']]);return z
    p=compute_iq(db,dest,folders);u=key[:2]
    result=[]
    if year:
        rs=rd(folders[0]/'counts.json')['counts'];result=qroll(db,folders,u,year,'UF_ANO',rs)
    else:
        # Retrospective scope; include only 2025/26 in cohort report, keep IQ
        # quality file usable across all source rows in 2015–2026.
        for folder in folders:
            yr=folder.name[3:]
            if yr in ('2025','2026'):result+=qroll(db,[folder],u,yr,'UF_2015_2026_RETROSPECTIVO',rd(folder/'counts.json')['counts'])
    z=dict(fp=fp,artifact=st(p),sha256=h(p),rows=result)
    atomic(mark,z);log('V5G_IQ',key,len(result),p.stat().st_size);return z
def deliver(a,key,z):
    # Authorized local-host transfer of a quality table, never microdata to Bequer.
    need(re.fullmatch(r'[A-Z]{2}_(20\d{2}|HIST)',key) is not None,'quality key')
    p=Path(z['artifact'][0]);folder=p.parent
    receipt=folder/'delivered.json';remote=f'{a.remote}/quality/{key}'
    if receipt.exists():
        x=rd(receipt);need(x['sha256']==z['sha256'],'delivery changed')
        cmd=f"test -s {remote}/clusters.parquet && test -s {remote}/ready.json && grep -Fq {z['sha256']} {remote}/ready.json"
        if subprocess.run(SSH+['bureta',cmd],timeout=90).returncode==0:return
    guard(a)
    subprocess.run(SSH+['bureta',f"umask 077; mkdir -p {remote}; chmod 700 {remote}; test \"$(df -PB1 {remote} | awk 'NR==2{{print $4}}')\" -gt {120*10**9+p.stat().st_size}"],check=True,timeout=90)
    remote_tmp=f'{remote}/clusters.{a.run_id}.incoming'
    subprocess.run(SCP+[str(p),f'bureta:{remote_tmp}'],check=True,timeout=1800)
    # Marker is published only after verified data; deterministic future reruns.
    cmd=f"umask 077; echo '{z['sha256']}  {remote_tmp}' | sha256sum -c - >/dev/null && mv -f {remote_tmp} {remote}/clusters.parquet"
    subprocess.run(SSH+['bureta',cmd],check=True,timeout=1800)
    marker=dict(key=key,sha256=z['sha256'],version='V5G',bytes=p.stat().st_size,
                scope='UF_2015_2026_RETROSPECTIVO' if key.endswith('_HIST') else 'UF_ANO',production_ready=False)
    temp=folder/'return.json';atomic(temp,marker)
    subprocess.run(SCP+[str(temp),f'bureta:{remote}/ready.{a.run_id}.incoming'],check=True,timeout=90)
    subprocess.run(SSH+['bureta',f'mv -f {remote}/ready.{a.run_id}.incoming {remote}/ready.json'],check=True,timeout=90)
    atomic(receipt,marker);log('V5G_RETURNED',key,p.stat().st_size)
def iq_report(a):
    rs=[];returns=[]
    for p in sorted((a.output/'private'/'quality').glob('*/done.json')):
        z=rd(p);rs+=z['rows'];returns.append(dict(key=p.parent.name,bytes=z['artifact'][1],returned=(p.parent/'delivered.json').is_file()))
    tsv(a.output/'quality_returned.tsv',returns)
    tsv(a.output/'iq_pcdt_ano.tsv',[add_q(r) for r in rollup(rs,['uf','ano','escopo','sub','pcdt','procgrp'],IQV)])
    tsv(a.output/'iq_uf_ano.tsv',[add_q(r) for r in rollup(rs,['uf','ano','escopo','sub','procgrp'],IQV)])
def iq(a):
    bind(a.output/'manifest.json',dict(version='V5G',mode='iq',code=h(__file__),remote=a.remote))
    db=con(a);done=set();hist=set();last=-1
    try:
        while True:
            guard(a)
            try:keys,s=remote_state(a)
            except (OSError,subprocess.TimeoutExpired):status(a,'V5G_RUNNING',stage='WAIT_SOURCE_SSH',bundles_done=len(done));time.sleep(60);continue
            for key in keys:
                guard(a)
                if key in done:continue
                status(a,'V5G_RUNNING',stage='IQ',active=key,bundles_done=len(done),bundles_ready=len(keys))
                x,folder=pull(a,key);z=make_quality(a,db,key,[folder],year=key[3:]);deliver(a,key,z);done.add(key)
                if len(done)%20==0:iq_report(a)
            # Once all twelve years available for a UF, calculate retrospective quality.
            for u in UF:
                if u in hist:continue
                want={f'{u}_{y}' for y in range(2015,2027)}
                if want<=done:
                    guard(a);status(a,'V5G_RUNNING',stage='IQ_HIST',uf=u,bundles_done=len(done),historical_done=len(hist))
                    folders=[a.output/'private'/'input'/k for k in sorted(want)]
                    z=make_quality(a,db,u+'_HIST',folders);deliver(a,u+'_HIST',z);hist.add(u)
            if len(done)+len(hist)!=last:iq_report(a);last=len(done)+len(hist)
            terminal=s.get('run_id')==a.run_id and s.get('status') in ('V5G_COMPLETE','V5G_FAILED','V5G_BUDGET_STOP')
            if terminal:
                k2,s2=remote_state(a)
                if s2.get('run_id')==a.run_id and set(k2)<=done:
                    status(a,'V5G_COMPLETE' if s2.get('status')=='V5G_COMPLETE' else 'V5G_PARTIAL_SOURCE',stage='IQ_RETURNED',bundles_done=len(done),bundles_ready=len(k2),historical_done=len(hist),source_status=s2.get('status'),production_ready=False);break
            status(a,'V5G_RUNNING',stage='WAIT_SOURCE_BUNDLE',bundles_done=len(done),bundles_ready=len(keys),historical_done=len(hist))
            time.sleep(60)
    finally:iq_report(a);db.close()
def contract(a):
    atomic(a.output/'contrato_pid.json',dict(version='V5G',scope='PRIVATE_EXPERIMENTAL_ONLY',
        row_files='private/month/UF/YYYYMM/AM.parquet or PA0604.parquet; immutable physical source row key source_file + source_row; checkpoint done.json',
        source='same native snapshot as V5F; AM all 2008-26; PA 0604 2025-26; all APAC contextual profiles for QC',
        record_fields={'pid_base':'ORIGINAL/C administrative potential; S episode only; U singleton. Never inferred real CNS',
          'pid_experimental':'same as base except V5E candidate M/G; PA propagation only unanimous AM exact key, full APAC known, no raw ref or contradiction',
          'q_vpp_dev05':'optional AM DEV group bound not individual probability; PA bound remains NULL because no validated transfer',
          'row_id':'AM compatible V5A; PA SHA256 namespace of source path and physical row'},
        quality='quality/UF_YYYY/clusters.parquet; optionally UF_HIST covering 2015-26 retrospective; published only with ready.json; join ref=pid_base camada ADMIN. EXP join pid_experimental camada EXP, fall back to ADMIN only when no EXP row (not NULL quality).',
        quality_axes='V5F four-axis observed IQ with AP_COIDADE fixed, AP_IDADE alias only if compatible, no inferred probability. All six full IQ dimensions remain nullable.',
        restrictions='UF-local cluster consistency, not proof of person, no interstate join; do NOT use IQ as probability. Never treat missing metrics as 0 or 1.',
        test_consumed=False,production_assignments=0,production_ready=False,
        use='Full source denominator in CQ; separate ADMIN vs EXP; no auto-release even if IQ > .95. V5E candidates prior DEV only. Protected independent validation and SABEIS keys/CQ required before production.'))
def pack(a):
    names=('status.json','manifest.json','contrato_pid.json','schema_idade.tsv','competencias.tsv','persistencia.tsv','uf_ano.tsv','pcdt_ano.tsv','idade_uf_ano.tsv','quality_returned.tsv','iq_pcdt_ano.tsv','iq_uf_ano.tsv')
    fs=[a.output/n for n in names if (a.output/n).is_file()];need(fs,'no reports');tmp=a.archive.with_suffix('.tmp')
    def write(material):
        with tarfile.open(tmp,'w:gz') as t:
            for p in material:need(not p.is_symlink(),'report symlink');t.add(p,arcname=p.name,recursive=False)
    write(fs)
    if tmp.stat().st_size>10*1024**2:
        keep=[]
        for p in fs:
            if p.name in ('pcdt_ano.tsv','iq_pcdt_ano.tsv'):
                z=a.output/('recente_'+p.name)
                with p.open() as f0:
                    rr=csv.DictReader(f0,delimiter='\t');tsv(z,[r for r in rr if r.get('ano','')>='2024'],rr.fieldnames)
                keep.append(z)
            else:keep.append(p)
        atomic(a.output/'exportacao.json',dict(scope='PCDT_2024_2026_SUMMARY',full_reports_local=True));keep.append(a.output/'exportacao.json');write(keep)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)
def selftest(a):
    db=con(a);make_map(db,{'M059':'012_ARU','C500':'OUTRO'})
    root=private(a.output/'fixture');inv=defaultdict(list)
    for c in ('202501','202502'):
        for s in SUBS:
            p=root/f'{s}_{c}.parquet'
            vals=f"('123456789123456','123','{c}','520001','M059','0604010001','F','65'),('','123','{c}','520001','M059','0604010001','F','65'),('','777','{c}','520001','M059','0604010001','F','61'),('','777','{c}','520001','M059','0604010001','F','61')" if s=='AM' else f"('234567891234567','456','{c}','520001','C500','0304010001','M','60')"
            copy(db,p,f'SELECT * FROM (VALUES {vals}) t(ap_cnspcn,ap_autoriz,ap_cmp,ap_gestao,ap_cidpri,ap_pripal,ap_sexo,ap_coidade)')
            inv[s,'GO',c]=[st(p)]
        p=root/f'PA_{c}.parquet'
        copy(db,p,f"""SELECT * FROM (VALUES ('123','{c}','520001','M059','0604010001','F','65','P'),
          ('123','{c}','520001','M059','0604010001','M','65','P'),('777','{c}','520001','M059','0604010001','F','61','S'),
          ('123','{c}','520001','M059','0604010001','F','65','B'),('456','{c}','520001','C500','0304010001','M','60','S'))
          t(pa_autoriz,pa_cmp,pa_gestao,pa_cidpri,pa_proc_id,pa_sexo,pa_idade,pa_docorig)""")
        inv['PA','GO',c]=[st(p)]
    # Test V5E carry/PA unanimity with a synthetic previous ledger. No actual labels or data.
    p=root/'prior.parquet';d=root/'delta.parquet'
    copy(db,p,f"""SELECT 'AM_202501.parquet' source_file,i::BIGINT source_row,sha256('am:row:v5a:AM_202501.parquet:'||i::VARCHAR) row_id,
       CASE WHEN i=0 THEN 'ORIGINAL' WHEN i=1 THEN 'C' ELSE 'S' END classe_base,
       CASE WHEN i IN (0,1) THEN 'R_'||sha256({q(REF_PREFIX)}||'123456789123456') ELSE 'S_'||sha256('v5a:episodio:52:777:202501') END pid_base FROM range(4) t(i)""")
    copy(db,d,f"""SELECT row_id,'G' classe_sombra,'G_'||sha256('fixture_cluster') pid_sombra,'G_EXPERIMENTAL' status_modelo,
       NULL::DOUBLE q_vpp_dev05,NULL::DOUBLE q_vpp_dev20 FROM {pq([p])} WHERE source_row>=2""")
    old_v5e=globals()['v5e_meta'];old_marker=globals()['marker_v5f']
    globals()['v5e_meta']=lambda u,c,fs:dict(base=str(p),delta=str(d)) if c=='202501' else None
    globals()['marker_v5f']=lambda *x:(None,None)
    x=month(a,db,inv,'GO','202501',root)
    globals()['v5e_meta']=old_v5e;globals()['marker_v5f']=old_marker
    y=month(a,db,inv,'GO','202502',root,fixture=True)
    need(x['n_am']==4 and x['n_pa']==4 and sum(r['candidatos_g'] for r in x['counts'])==3,'candidate/PA unanimity')
    need(sum(r['recuperaveis_c'] for r in x['counts'])==2,'C and PA conflict veto')
    need(sum(r['idade_informada'] for r in x['counts'] if r['sub']!='PA')==6,'AP_COIDADE')
    need(month(a,db,inv,'GO','202502',root,fixture=True)==y,'replay')
    private(a.output/'ready');private(a.output/'bundles');bundle(a,db,'GO','2025')
    folder=a.output/'bundles'/'GO_2025';shutil.copyfile(a.output/'ready'/'GO_2025.json',folder/'ready.json')
    z=make_quality(a,db,'GO_2025',[folder],year='2025')
    need(db.execute(f"SELECT count(*) FROM {pq([z['artifact'][0]])} WHERE camada='ADMIN' AND iq_pid_radar_obs=1 AND p_vinculo IS NULL").fetchone()[0]>=1,'corrected IQ')
    need(db.execute(f"SELECT count(*) FROM {pq([z['artifact'][0]])} WHERE camada='EXP' AND iq_pid_radar_obs IS NULL").fetchone()[0]==1,'G one-month no confidence')
    report_source(a,inv);iq_report(a);contract(a);a.archive=a.output/'fixture.tar.gz';pack(a)
    with tarfile.open(a.archive) as t:need(not any(n.endswith('.parquet') or '/' in n for n in t.getnames()),'aggregate only')
    db.close();log('SELFTEST_OK V5G: corrected age, original retention, candidate and unanimous PA, IQ layers, conservation, checksums and replay')
def main():
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('source','iq','self-test','pack'));p.add_argument('--output',required=True,type=Path)
    p.add_argument('--mapping',type=Path,default=Path(__file__).with_name('pcdt_cid_20260704.json'))
    p.add_argument('--budget-min',type=int,default=480);p.add_argument('--memory',default='14GB');p.add_argument('--threads',type=int,default=3)
    p.add_argument('--max-rss-gib',type=int,default=24);p.add_argument('--remote',default='/var/tmp/erlen_v5g_bureta_ferre')
    p.add_argument('--run-id',default='manual');p.add_argument('--archive',type=Path)
    a=p.parse_args();a.output=private(a.output);private(a.output/'private');a.start=time.monotonic();a.progress={}
    need(h(f.__file__)==F_PIN,'V5F dependency pin')
    if a.mode=='pack':pack(a);return
    if a.mode=='self-test':selftest(a);return
    need((os.uname().nodename.split('.')[0],a.mode) in (('bureta','source'),('pipeta','iq')),'host assignment')
    need(h(a.mapping)==MAP_SHA,'PCDT map pin');status(a,'V5G_RUNNING',stage='PREFLIGHT');contract(a)
    try:
        if a.mode=='source':source(a)
        else:iq(a)
    except (f.Stop,KeyboardInterrupt) as e:status(a,'V5G_BUDGET_STOP',reason=str(e));raise SystemExit(75)
    except Exception as e:status(a,'V5G_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
