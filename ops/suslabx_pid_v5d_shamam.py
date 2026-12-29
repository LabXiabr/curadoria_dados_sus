#!/usr/bin/env python3
"""V5D SHAMAM-PID: DEV only. Sparse person/episode descriptors, exact broad
retrieval, family-wise distances before/after SVD, greedy ML competition.
No labelled reserve, no changes to V5A/B/C, no production/PID writes.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,contextlib,csv,fcntl,gc,hashlib,itertools,json,math,shutil,tarfile,time,traceback
from pathlib import Path
from types import SimpleNamespace
import numpy as np
import pandas as pd
from scipy import sparse
from sklearn.feature_extraction.text import CountVectorizer,TfidfTransformer
from sklearn.decomposition import TruncatedSVD
from sklearn.preprocessing import normalize,StandardScaler
from sklearn.covariance import OAS
from sklearn.linear_model import SGDClassifier
from sklearn.ensemble import HistGradientBoostingClassifier,RandomForestClassifier,ExtraTreesClassifier
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits
import suslabx_pid_v5b_overnight as b
import suslabx_pid_v5b_distribuido as d5

v=b.v;need=v.need;log=v.log;stat=v.stat;sha=v.sha;read=v.read;atomic=v.atomic;q=v.q;pq=v.pq
ROOT=b.ROOT; V2=ROOT/'med_traj_v2_go_sp_20261213';V3=ROOT/'med_traj_v3_go_sp_20261215'
OUT=ROOT/'pid_v5d_20261228';PIPE=Path('/var/tmp/erlen_v5d_pipeta_ferre')
BUNDLE=Path('/var/tmp/erlen_v5d_bundle_ferre')
FAMILIES=('CLI','TER','MED','DEM','ADM','TIME','IX')
SCENARIOS={
 'LONG':('FIT_C_LONG','GATE_LONG','CAL_LONG'),
 'MEDIUM':('FIT_C_GAP','GATE_GAP','CAL_GAP'),
}
# Native AM field allowlist. Unknown fields are inventoried, not blindly
# vectorized (they may contain CNS/CPF/auth or source-specific identifiers).
CATEG={
 'CLI':'ap_cidpri ap_cidsec ap_cidcas am_transpl am_gestant',
 'TER':'ap_coduni ap_gestao ap_munpcn ap_municip ap_ufmun ap_ufdif ap_mndif ap_mn_ind am_municip ap_unisol',
 'MED':'ap_pripal',
 'DEM':'ap_sexo ap_racacor ap_ufnacio ap_coidade',
 'ADM':'ap_catend ap_condic ap_tpapac ap_tpaten ap_tpups ap_tippre ap_nat_jur',
}
NUMS={
 'am_peso':('DEM',1,400,5),'am_altura':('DEM',30,250,5),
 'am_qtdtran':('CLI',0,30,1),'ap_idade':('DEM',0,120,5),
 'ap_vl_ap':('MED',0,1e9,0),'ap_qtdapr':('MED',0,1e8,0),
 'ap_qtdsol':('MED',0,1e8,0),'ap_vl_sol':('MED',0,1e9,0),
}
DATE_FIELDS=('ap_dtaut','ap_dtsolic','ap_dtinic','ap_dtfim','ap_dtocor')
OUTCOMES={'ap_obito','ap_alta','ap_perman','ap_transf','ap_encerr','ap_motsai'}
ID_EXCLUDED={'ap_cnspcn','ap_cpfpcn','ap_autoriz','ap_ceppcn','ap_cnsmed','ap_cnpjcpf','ap_cnpjmnt','ap_cnpj','ap_cpf','ap_mvm','ap_cmp'}
PIN_B='049e801dc2c8c8fae655b115f55358e5975f27364571276075bf67863055da1e'
PIN_D='3d1653af320150fcf36ef95041d0818becdc63aaf0e46186746863e6e3dd0818'
def bind(p,obj):
    obj=json.loads(json.dumps(obj,sort_keys=True))
    if p.exists():need(read(p)==obj,'checkpoint configuration changed '+str(p))
    else:atomic(p,obj)
    return sha(p)
def status(a,state,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=state,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
          budget_minutes=a.budget_min,production_assignments=0,test_consumed=False,independent_test_required=True,
          validation='EXPOSED_DEV_ONLY',**a.progress))
def guard(a):
    b.guard(a)
def cols(db,files):
    return {str(x[0]).lower() for x in db.execute('DESCRIBE SELECT * FROM '+pq(files)).fetchall()}
def stlist(paths):
    return [stat(p) for p in paths]
def slist(expr):
    return 'list_filter(['+','.join(expr)+'],lambda x:x IS NOT NULL)'
def concat(parts):
    return 'list_concat('+','.join(parts)+')' if len(parts)>1 else parts[0]
def cat(field,fam,available):
    if field not in available:return 'NULL::VARCHAR'
    x=f"upper(trim(CAST(r.{field} AS VARCHAR)))"
    zero="" if field in ('am_transpl','am_gestant','ap_condic','ap_mndif','ap_mn_ind') else f" AND NOT regexp_full_match({x},'0+')"
    return f"CASE WHEN regexp_full_match({x},'[A-Z0-9]{{1,12}}'){zero} THEN {q(fam+'|'+field+'=')}||{x} END"
def numeric(field,fam,lo,hi,width,available):
    if field not in available:return 'NULL::VARCHAR'
    x=f'try_cast(r.{field} AS DOUBLE)'
    y=f'floor({x}/{width})' if width else f'floor(ln(1+{x})*2)'
    return f"CASE WHEN {x} BETWEEN {lo} AND {hi} THEN {q(fam+'|'+field+'_bin=')}||CAST(CAST({y} AS BIGINT) AS VARCHAR) END"
def date_rel(field,comp,available):
    if field not in available:return 'NULL::VARCHAR'
    x=f'trim(CAST(r.{field} AS VARCHAR))'
    y=f"try_cast(substr({x},1,4) AS INTEGER)*12+try_cast(substr({x},5,2) AS INTEGER)-1"
    diff=f'({y})-{v.mi(comp)}'
    # Only relative months within plausible range; no exact dates/timestamps.
    # Dates after observed competence are not used as predictive features.
    return f"CASE WHEN regexp_full_match({x},'20[0-9]{{2}}(0[1-9]|1[0-2])([0-9]{{2}})?') AND ({diff}) BETWEEN -60 AND 0 THEN {q('TIME|'+field+'_lag=')}||CAST(floor(({diff})/3)::INTEGER AS VARCHAR) END"
def native_expr(available,comp):
    exp=[]
    for fam,fields in CATEG.items():
        for f in fields.split():exp.append(cat(f,fam,available))
    for f,(fam,l,h,w) in NUMS.items():exp.append(numeric(f,fam,l,h,w,available))
    for f in DATE_FIELDS:exp.append(date_rel(f,comp,available))
    for f,g,nm in [('ap_cidpri','ap_cidsec','CID_CID'),('ap_cidpri','ap_cidcas','CID_CAUSA'),
                   ('ap_cidpri','ap_pripal','CID_MED'),('ap_coduni','ap_pripal','CNES_MED'),
                   ('ap_munpcn','ap_coduni','MUN_CNES'),('ap_munpcn','ap_cidpri','MUN_CID'),
                   ('am_transpl','ap_cidpri','TRANSPL_CID'),('am_gestant','ap_cidpri','GEST_CID')]:
        if {f,g}<=available:
            # Same native tuple co-occurrence; zero/invalid values are absent.
            exp.append(f"{q('IX|'+nm+'=')}||({cat(f,'A',available)})||'>'||({cat(g,'B',available)})")
    return slist(exp)
def month_sidecar(a,db,uf,comp,fs,base):
    out=b.safe_dir(base/'months');dst=out/(comp+'.parquet');mark=dst.with_suffix('.json')
    mon=V2/'private'/f'mes_{uf}_{comp}'/'mensal.parquet'
    if not mon.exists():raise RuntimeError('missing monthly source checkpoint '+str(mon))
    src=[b.d.b.checked(V2,mon)]+fs;v.verify(src)
    fp=dict(code=a.code,sources=src,uf=uf,competencia=comp)
    if mark.exists():
        ck=read(mark);need(ck['fingerprint']==fp and ck['file']==stat(dst),'native sidecar checkpoint mismatch')
        return dst,ck['coverage']
    guard(a);files=[x[0] for x in fs];available=cols(db,files)
    need({'ap_autoriz','ap_cmp'}<=available,'native keys missing')
    exp=native_expr(available,comp)
    v.copy(db,dst,f"""WITH r0 AS (SELECT sha256({q(uf+':')}||m.auth) eid,{exp} toks
          FROM {pq(files)} r JOIN {pq([mon])} m
          ON trim(CAST(r.ap_autoriz AS VARCHAR))=m.auth 
          WHERE trim(CAST(r.ap_cmp AS VARCHAR))={q(comp)} AND m.m={v.mi(comp)}
          AND m.cm_first=m.m AND m.cm_last=m.m)
        SELECT eid,{v.mi(comp)}::INTEGER m,list_sort(list_distinct(flatten(list(toks)))) tokens
        FROM r0 GROUP BY eid ORDER BY eid""")
    n,k=db.execute(f'SELECT count(*),count(DISTINCT eid) FROM {pq([dst])}').fetchall()[0]
    need(n==k,'sidecar grain')
    incl={f for x in CATEG.values() for f in x.split()}|set(NUMS)|set(DATE_FIELDS)
    coverage=[dict(uf=uf,competencia=comp,coluna=x,tratamento=('INCLUIDA' if x in incl else 'CHAVE_OU_IDENTIFICADOR' if x in ID_EXCLUDED else 'DESFECHO_NAO_USADO' if x in OUTCOMES else 'NAO_CLASSIFICADA_EXCLUIDA'),episodios=n) for x in sorted(available)]
    v.verify(src);atomic(mark,dict(fingerprint=fp,file=stat(dst),coverage=coverage))
    log('NATIVE_MONTH',uf,comp,n,len(available&incl),'fields')
    return dst,coverage

def one_list(col,fam,tag):
    return f"list_transform(coalesce(e.{col},[]::VARCHAR[]),lambda x:{q(fam+'|'+tag+'=')}||x)"
def pair_list(c1,c2,tag,same=False):
    # Bound cross products; deterministic lexical order in V2 arrays.
    ac=f'list_slice(coalesce(e.{c1},[]::VARCHAR[]),1,12)'
    bc=f'list_slice(coalesce(e.{c2},[]::VARCHAR[]),1,12)'
    if same:bc=f'list_filter({bc},lambda y:y>x)'
    return f"flatten(list_transform({ac},lambda x:list_transform({bc},lambda y:{q('IX|'+tag+'=')}||x||'>'||y)))"
def ep_tokens():
    cats=[('meds','MED','med'),('cids','CLI','cid'),('muns','TER','mun'),('cneses','TER','cnes'),
          ('rac','DEM','race'),('gest','ADM','gest'),('flows','TER','flow'),('regimens','MED','reg'),('dose_patterns','MED','dose')]
    ps=[one_list(*x) for x in cats]
    ps+=["list_transform(coalesce(e.cids,[]::VARCHAR[]),lambda x:'CLI|cid3='||substr(x,1,3))",
         "list_transform(coalesce(e.meds,[]::VARCHAR[]),lambda x:'MED|med6='||substr(x,1,6))"]
    ps += [pair_list('cids','cids','CID_CID_EP',True),pair_list('cids','meds','CID_MED_EP'),
           pair_list('muns','cids','MUN_CID_EP'),pair_list('cneses','meds','CNES_MED_EP'),
           pair_list('muns','cneses','MUN_CNES_EP')]
    ex=[]
    for f,fam,delta in [('sx','DEM',1),('peso','DEM',5),('altura','DEM',5),('nm','TIME',1),
                         ('regimen_changes','TIME',1),('ap_start_obs','ADM',1),('ap_end_obs','ADM',1),
                         ('amin','DEM',5),('amax','DEM',5)]:
        ex.append(f"CASE WHEN e.{f} IS NOT NULL THEN {q(fam+'|'+f+'_bin=')}||CAST(floor(e.{f}/{delta})::BIGINT AS VARCHAR) END")
    ex += ["CASE WHEN e.qty>=0 THEN 'MED|qty_log='||CAST(floor(ln(1+e.qty)*2)::INTEGER AS VARCHAR) END",
           "CASE WHEN e.blo IS NOT NULL AND e.bhi IS NOT NULL THEN 'DEM|birth_year='||CAST(floor((e.blo+e.bhi)/24)::INTEGER AS VARCHAR) END",
           "'TIME|season='||CAST(e.m0%12 AS VARCHAR)",
           "CASE WHEN e.first_mun IS NOT NULL AND e.last_mun IS NOT NULL AND e.first_mun<>e.last_mun THEN 'IX|MUN_MOVE_EP='||e.first_mun||'>'||e.last_mun END",
           "CASE WHEN e.first_cnes IS NOT NULL AND e.last_cnes IS NOT NULL AND e.first_cnes<>e.last_cnes THEN 'IX|CNES_MOVE_EP='||e.first_cnes||'>'||e.last_cnes END",
           "CASE WHEN e.prev_m1<e.m0 AND e.m0-e.prev_m1<=36 AND e.prev_mun IS NOT NULL AND e.first_mun IS NOT NULL AND e.prev_mun<>e.first_mun THEN 'IX|MUN_MOVE_HIST='||e.prev_mun||'>'||e.first_mun END",
           "CASE WHEN e.prev_m1<e.m0 AND e.m0-e.prev_m1<=36 AND e.prev_cnes IS NOT NULL AND e.first_cnes IS NOT NULL AND e.prev_cnes<>e.first_cnes THEN 'IX|CNES_MOVE_HIST='||e.prev_cnes||'>'||e.first_cnes END",
           "CASE WHEN e.prev_m1<e.m0 AND e.m0-e.prev_m1<=36 THEN 'TIME|between_ep='||CAST(floor((e.m0-e.prev_m1)/3)::INTEGER AS VARCHAR) END"]
    ps += [slist(ex),'coalesce(n.tokens,[]::VARCHAR[])']
    return concat(ps)

def make_profiles(a,db,folder,ep_sql,sidepaths,dest):
    # Each anchor identity is represented by last twelve observed episodes in
    # its historical period. Keep all refs, not a sample of the distractors.
    guard(a)
    for t0 in ('episodes','ep','side_ep'):
        db.execute('DROP TABLE IF EXISTS '+t0).fetchall()
    db.execute(f"""CREATE TEMP TABLE episodes AS SELECT *,count(*) OVER(PARTITION BY id) totalne
        FROM ({ep_sql}) QUALIFY row_number() OVER(PARTITION BY id ORDER BY m1 DESC,eid)<=12""").fetchall()
    n,nd=db.execute('SELECT count(*),count(DISTINCT eid) FROM episodes').fetchall()[0]
    need(n==nd,'episode grain')
    db.execute("""CREATE TEMP TABLE ep AS SELECT *,lag(m1) OVER w prev_m1,
       lag(last_mun) OVER w prev_mun,lag(last_cnes) OVER w prev_cnes
       FROM episodes WINDOW w AS (PARTITION BY id ORDER BY m0,m1,eid)""").fetchall()
    if sidepaths:
        db.execute(f"""CREATE TEMP TABLE side_ep AS SELECT e.eid,list_sort(list_distinct(flatten(list(s.tokens)))) tokens
           FROM ep e JOIN {pq(sidepaths)} s ON e.eid=s.eid AND s.m BETWEEN e.m0 AND e.m1 GROUP BY e.eid""").fetchall()
    else:db.execute('CREATE TEMP TABLE side_ep(eid VARCHAR,tokens VARCHAR[])').fetchall()
    expr=ep_tokens()
    # list() preserves term frequency across truncated historic episodes;
    # native terms within an episode are binary. No person/auth identifier in tokens.
    v.copy(db,dest,f"""SELECT e.id,bit_or(e.sx) sx,max(e.blo) blo,min(e.bhi) bhi,min(e.m0) m0,max(e.m1) m1,
       count(*) ne,max(totalne) totalne,
       first(e.first_mun ORDER BY e.m0,e.eid) FILTER(WHERE e.first_mun IS NOT NULL) first_mun,
       last(e.last_mun ORDER BY e.m1,e.eid) FILTER(WHERE e.last_mun IS NOT NULL) last_mun,
       first(e.first_cnes ORDER BY e.m0,e.eid) FILTER(WHERE e.first_cnes IS NOT NULL) first_cnes,
       last(e.last_cnes ORDER BY e.m1,e.eid) FILTER(WHERE e.last_cnes IS NOT NULL) last_cnes,
       median(e.peso) peso,median(e.altura) altura,avg(e.qty) qty,
       list_sort(list_distinct(flatten(list(e.cids)))) cids,
       list_sort(list_distinct(flatten(list(e.meds)))) meds,
       flatten(list({expr} ORDER BY e.m0,e.eid)) tokens,
       count(*) FILTER(WHERE n.eid IS NOT NULL) native_episodes
       FROM ep e LEFT JOIN side_ep n USING(eid) GROUP BY e.id ORDER BY e.id""")
    n,k,bad=db.execute(f"""SELECT count(*),count(DISTINCT id),count(*) FILTER(WHERE NOT regexp_full_match(id,'[0-9a-f]{{64}}'))
                        FROM {pq([dest])}""").fetchall()[0]
    need(n==k and not bad,'profile grain')
    for t0 in ('episodes','ep','side_ep'):db.execute('DROP TABLE '+t0).fetchall()
    log('PROFILES',dest.name,n)
    return n

def scenario_plans(uf,lane):
    plans=b.d.v3m.plans()
    out={z:b.d.custom_plan(plans,uf,z)[0] for z in SCENARIOS[lane]}
    need(len({p['anchor'] for p in out.values()})==1,'one common anchor expected')
    return out
def period_paths(p,uf):return b.d.b.episodes(V2,p,uf)
def period_audit(p):return b.d.b.audits(V2,p)
def prepare(a,uf,lane):
    need(os.uname().nodename.split('.')[0]=='bureta','prepare only on bureta')
    bundle0,freeze=d5.bundle_verify(d5.BUNDLE)
    plan=scenario_plans(uf,lane);anchor=next(iter(plan.values()))['anchor']
    srcroot=Path(read(V2/'manifest.json')['config']['root'])
    cfg=read(V2/'manifest.json')['config']
    months=sorted({m for p in plan.values() for period in ('anchor','target') for m in b.d.b.months(p[period])})
    files={m:[] for m in months}
    for sub,u,c,rel,size,mt in cfg['inputs']:
        if sub=='AM' and u==uf and str(c) in files:
            files[str(c)].append([str((srcroot/rel).resolve()),size,mt])
    root=b.safe_dir(BUNDLE/uf);dest=b.safe_dir(root/lane);mark=dest/'bundle.json'
    held=V3/'private/reserve/heldout.parquet';heldst=b.d.b.checked(V3,held)
    # All historical references from the V2 anchor, but no reserved refs.
    anc=period_paths(anchor,uf);aud=period_audit(anchor)
    sources=[b.d.b.checked(V2,p) for p in anc+aud]
    for z,p in plan.items():
        sources += [b.d.b.checked(V2,x) for x in period_paths(p['target'],uf)]
        sources.append(b.d.b.checked(V3,b.d.b.sample(V3,p)))
    fp=dict(code=a.code,uf=uf,lane=lane,plan=plan,v4d_bundle=sha(d5.BUNDLE/'bundle.json'),
            caps=a.caps,sources=sources,held_stamp=heldst[1:],native=[f for x in files.values() for f in x])
    if mark.exists():
        old=read(mark);need(old['fingerprint_sha256']==sha(dest/'building.json') and read(dest/'building.json')==json.loads(json.dumps(fp)),'prepared bundle changed')
        verify_bundle(dest,uf,lane);log('BUNDLE_REUSE',uf,lane);return
    bind(dest/'building.json',fp)
    db=b.con(a,threads=a.sql_threads,memory=a.memory)
    side={};coverage=[]
    try:
        for comp in months:
            guard(a)
            status(a,'V5D_PREPARING',stage='NATIVE_MONTHS',current_month=comp,completed_months=len(side),planned_months=len(months))
            if not files[comp]:continue
            z=month_sidecar(a,db,uf,comp,files[comp],root)
            if z is not None:
                dst,c=z;side[comp]=dst;coverage.extend(c)
        v.save_tsv(dest/'campos_nativos.tsv',coverage)
        db.execute(f'CREATE TEMP VIEW held AS SELECT ref FROM {pq([held])}').fetchall()
        bucket=lambda x:"hash('v4g_person_20261222:'||"+x+")%100"
        allowed=f"{bucket('e.ref')}<90 AND NOT EXISTS(SELECT 1 FROM held h WHERE h.ref=e.ref)"
        status(a,'V5D_PREPARING',stage='HISTORICAL_PROFILES',completed_months=len(side),planned_months=len(months))
        aout=dest/'anchors.parquet'
        amark=dest/'anchors.json';ap=[side[m] for m in b.d.b.months(anchor) if m in side]
        afp=dict(base=sha(dest/'building.json'),period=anchor,side=stlist(ap))
        if amark.exists():need(v.done(amark,afp),'anchor checkpoint')
        else:
            sql=f"""SELECT e.ref id,e.* FROM {pq(anc)} e JOIN {pq(aud)} g USING(ref)
                WHERE g.ok AND {allowed}"""
            make_profiles(a,db,dest,sql,ap,aout);v.checkpoint(amark,afp,[aout])
        db.execute('CREATE TEMP VIEW anchor AS SELECT id FROM '+pq([aout])).fetchall()
        arts=[aout,dest/'campos_nativos.tsv'];summary=[]
        for z,p in plan.items():
            guard(a);role=b.d.ZROLES[z];cap=a.caps[role]
            target0=freeze['blocks'][uf][z][1];tpath=dest/f'targets_{z}.parquet';meta=dest/f'meta_{z}.parquet';mask=dest/f'mask_{z}.parquet'
            m0=dest/f'{z}_done.json';sample=b.d.b.sample(V3,p)
            zp=[side[m] for m in b.d.b.months(p['target']) if m in side]
            sfp=dict(base=sha(dest/'building.json'),source=stat(target0),sample=stat(sample),side=stlist(zp),anchor=stat(aout))
            if m0.exists():
                need(v.done(m0,sfp),'target checkpoint')
            else:
                # Fixed representative before ranking; no label-dependent sampling.
                db.execute(f"""CREATE OR REPLACE TEMP TABLE chosen AS SELECT *
                    FROM {pq([target0])} WHERE {bucket('truth')}<90
                    QUALIFY row_number() OVER(PARTITION BY truth ORDER BY hash('v5b_episode:'||eid),eid)=1
                    ORDER BY hash('v5d_groups:'||truth),truth LIMIT {int(cap)}""").fetchall()
                need(db.execute('SELECT count(*) FROM chosen JOIN held h ON chosen.truth=h.ref').fetchall()[0][0]==0,'reserve target leak')
                v.copy(db,meta,'SELECT * FROM chosen ORDER BY eid')
                v.copy(db,mask,f"""SELECT DISTINCT s.ref id FROM {pq([sample])} s JOIN anchor a ON s.ref=a.id
                    WHERE hash('v3_open:'||s.ref)%5=0 ORDER BY id""")
                mismatch=db.execute(f"""SELECT count(*) FROM chosen c WHERE c.known IS DISTINCT FROM
                  EXISTS(SELECT 1 FROM anchor a WHERE a.id=c.truth AND NOT EXISTS(SELECT 1 FROM {pq([mask])} m WHERE m.id=a.id))""").fetchall()[0][0]
                need(mismatch==0,'anchor availability disagrees with previous open-set labels')
                sql=f"""SELECT e.eid id,e.* FROM {pq(period_paths(p['target'],uf))} e
                    JOIN chosen c ON c.eid=e.eid AND c.truth=e.ref"""
                n=make_profiles(a,db,dest,sql,zp,tpath)
                need(n==db.execute('SELECT count(*) FROM chosen').fetchall()[0][0],'target profile population')
                v.checkpoint(m0,sfp,[tpath,meta,mask])
            row=v.rows(db,f"""SELECT count(*) groups,count(*) FILTER(WHERE known) known,
                    count(*) FILTER(WHERE unknown_reason='NATURAL') natural_unknown,
                    count(*) FILTER(WHERE unknown_reason='MASKED') masked_unknown
                    FROM {pq([meta])}""")[0]
            summary.append(dict(uf=uf,lane=lane,scenario=z,role=role,**row))
            arts.extend((tpath,meta,mask));log('DEV_READY',uf,z,row)
        # Assert no person in multiple roles for this lane.
        s=" UNION ALL ".join(f"SELECT truth,{q(b.d.ZROLES[z])} role FROM {pq([dest/f'meta_{z}.parquet'])}" for z in plan)
        need(db.execute(f'SELECT count(*) FROM (SELECT truth FROM ({s}) GROUP BY truth HAVING count(DISTINCT role)>1)').fetchall()[0][0]==0,'cross-role overlap')
        v.verify(sources+[heldst]+fp['native']);v.verify(freeze['block_stats'])
        v.save_tsv(dest/'amostragem.tsv',summary);arts.append(dest/'amostragem.tsv')
        # Materialize content checksums, not raw paths/credentials. Building
        # metadata stays local to bureta and is not copied to pipeta.
        rec=dict(scope='V5D_DEV_NO_RESERVE',uf=uf,lane=lane,code=a.code,source_bundle=fp['v4d_bundle'],fingerprint_sha256=sha(dest/'building.json'),
                 files={p.name:dict(bytes=p.stat().st_size,sha256=sha(p)) for p in arts})
        atomic(mark,rec)
        log('V5D_BUNDLE_READY',uf,lane,len(arts),sum(x['bytes'] for x in rec['files'].values()))
    finally:db.close()

def verify_bundle(folder,uf,lane):
    z=read(folder/'bundle.json')
    need(z['scope']=='V5D_DEV_NO_RESERVE' and z['uf']==uf and z['lane']==lane and z['code']==sha(__file__)
         and z['source_bundle']==sha(d5.BUNDLE/'bundle.json'),'bundle provenance')
    expected={'anchors.parquet','amostragem.tsv','campos_nativos.tsv'}|{f'{k}_{s}.parquet' for s in SCENARIOS[lane] for k in ('targets','meta','mask')}
    need(set(z['files'])==expected,'bundle file inventory')
    for n,x in z['files'].items():
        p=folder/n
        need(p.is_file() and not p.is_symlink() and p.stat().st_size==x['bytes'] and sha(p)==x['sha256'],'bundle integrity '+n)
    return z

# ---- Representation and retrieval ----
def identity(x):return x
def docs(db,path,family=None,ids=None):
    sql=f'SELECT p.tokens FROM {pq([path])} p'
    if ids is None:sql+=' ORDER BY p.id'
    else:
        db.register('wanted_doc',pd.DataFrame({'id':ids,'ord':np.arange(len(ids),dtype=np.int64)}))
        sql+=' JOIN wanted_doc w USING(id) ORDER BY w.ord'
    try:
        c=db.execute(sql)
        while True:
            rr=c.fetchmany(4096)
            if not rr:break
            for (tokens,) in rr:
                yield [str(s) for s in (tokens or []) if s is not None and (family is None or str(s).startswith(family+'|'))]
    finally:
        if ids is not None:db.unregister('wanted_doc')
def train_repr(fitdocs,maxdim,maxfeatures=100000):
    cv=CountVectorizer(analyzer=identity,min_df=2,max_features=maxfeatures,dtype=np.float32)
    try:X=cv.fit_transform(fitdocs)
    except ValueError:return None
    if X.shape[1]<2 or X.shape[0]<3:return None
    tf=TfidfTransformer(sublinear_tf=True,norm='l2').fit(X)
    W=tf.transform(X).astype(np.float32)
    n=min(maxdim,W.shape[1]-1,W.shape[0]-1)
    if n<2:return None
    sv=TruncatedSVD(n_components=n,n_iter=5,random_state=621).fit(W)
    Z=sv.transform(W)
    # Shrinkage handles correlated/near-singular latent components.
    cvm=OAS().fit(Z);ev,Q=np.linalg.eigh(cvm.covariance_)
    white=(Q*(1/np.sqrt(np.maximum(ev,1e-6))))@Q.T
    return dict(cv=cv,tf=tf,sv=sv,white=white.astype(np.float32),n=n,explained=float(np.sum(sv.explained_variance_ratio_)))
def transform(rep,docs0):
    X=rep['cv'].transform(docs0).tocsr().astype(np.float32)
    W=rep['tf'].transform(X).tocsr().astype(np.float32)
    Z=rep['sv'].transform(W).astype(np.float32)
    return X,W,Z
def meta_frame(db,path):
    return db.execute(f"""SELECT id,sx,blo,bhi,m0,m1,ne,totalne,first_mun,last_mun,first_cnes,last_cnes,
          peso,altura,qty,native_episodes FROM {pq([path])} ORDER BY id""").fetchdf()
def topk(ix,s,k,positive=False):
    ok=np.isfinite(s)&((s>0) if positive else True)
    ii=np.flatnonzero(ok)
    if not len(ii):return np.empty(0,np.int32)
    if len(ii)>k:
        threshold=np.partition(s[ii],len(ii)-k)[len(ii)-k]
        ii=ii[s[ii]>=threshold]
    return ix[ii[np.lexsort((ix[ii],-s[ii]))[:k]]].astype(np.int32)
def birth_year(df):
    return np.floor((df.blo.to_numpy(float)+df.bhi.to_numpy(float))/24)
def retrieval(a,am,tm,AX,AW,AZ,TX,TW,TZ,white,masked,routes,k):
    # Every allowed historical ref in broad demographic blocks, no location,
    # therapy, facility or PCDT required. Exact top-K, bounded batch memory.
    route_names=list(routes);out={r:[np.empty(0,np.int32) for _ in range(len(tm))] for r in route_names}
    azw=AZ@white if 'MAHAL' in routes else None;tzw=TZ@white if 'MAHAL' in routes else None
    AC=normalize(AX,copy=True).tocsr() if 'COUNT' in routes else None
    TC=normalize(TX,copy=True).tocsr() if 'COUNT' in routes else None
    BC=AX.copy() if 'BINARY' in routes else None;BT=TX.copy() if 'BINARY' in routes else None
    if BC is not None:
        BC.data[:]=1;BT.data[:]=1
        BC=normalize(BC,copy=False).tocsr();BT=normalize(BT,copy=False).tocsr()
    ay=birth_year(am);ty=birth_year(tm);asx=am.sx.to_numpy();tsx=tm.sx.to_numpy()
    alo=am.blo.to_numpy(float);ahi=am.bhi.to_numpy(float)
    tlo=tm.blo.to_numpy(float);thi=tm.bhi.to_numpy(float)
    am1=am.m1.to_numpy(float);tm0=tm.m0.to_numpy(float)
    pools=np.zeros(len(tm),np.int32)
    for sex in (1,2):
      for yr in sorted(set(ty[(tsx==sex)&np.isfinite(ty)])):
        guard(a);tt=np.flatnonzero((tsx==sex)&(ty==yr))
        ix=np.flatnonzero((asx==sex)&(np.abs(ay-yr)<=2)&~masked)
        if not len(ix):continue
        # Matrix products per broad demographic group, not a global cartesian.
        for start in range(0,len(tt),24):
            guard(a);ii=tt[start:start+24]
            valid=(alo[ix,None]<=thi[ii]+12)&(ahi[ix,None]>=tlo[ii]-12)
            # Strictly historical; permit long gaps (not a six-month veto).
            valid&=am1[ix,None]<tm0[ii]
            pools[ii]=valid.sum(axis=0)
            for r in route_names:
                if r=='COUNT':S=(AC[ix]@TC[ii].T).toarray()
                elif r=='BINARY':S=(BC[ix]@BT[ii].T).toarray()
                elif r=='TFIDF':S=(AW[ix]@TW[ii].T).toarray()
                elif r=='MAHAL':
                    u=azw[ix];w=tzw[ii]
                    S=2*u@w.T-(u*u).sum(axis=1)[:,None]-(w*w).sum(axis=1)[None,:]
                    # zero vectors do not support a distance decision
                    S[(np.linalg.norm(AZ[ix],axis=1)==0),:]=-np.inf
                    S[:,np.linalg.norm(TZ[ii],axis=1)==0]=-np.inf
                else:
                    dim=min(int(r[3:]),AZ.shape[1])
                    u=normalize(AZ[ix,:dim]);w=normalize(TZ[ii,:dim]);S=u@w.T
                S[~valid]=-np.inf
                for j,ind in enumerate(ii):out[r][ind]=topk(ix,S[:,j],k,positive=r!='MAHAL')
    return out,pools

def sparse_dist(A,B,ia,ib):
    x=A[ia];y=B[ib];d=(x-y).tocsr();ab=abs(d)
    l1=np.asarray(ab.sum(axis=1)).ravel();l2=np.sqrt(np.asarray(d.power(2).sum(axis=1)).ravel())
    l3=np.cbrt(np.asarray(ab.power(3).sum(axis=1)).ravel());linf=ab.max(axis=1).toarray().ravel()
    dot=np.asarray(x.multiply(y).sum(axis=1)).ravel()
    den=np.sqrt(np.asarray(x.power(2).sum(axis=1)).ravel()*np.asarray(y.power(2).sum(axis=1)).ravel())
    cos=np.divide(dot,den,out=np.zeros_like(dot),where=den>0)
    xx=x.copy();xx.data[:]=1;yy=y.copy();yy.data[:]=1
    inter=np.asarray(xx.multiply(yy).sum(axis=1)).ravel();union=np.diff(xx.indptr)+np.diff(yy.indptr)-inter
    jac=np.divide(inter,union,out=np.zeros_like(inter),where=union>0)
    return np.column_stack([l1,l2,l3,linf,1-cos,1-jac,den>0,inter]).astype(np.float32)
def dense_dist(A,B,ia,ib,white):
    x=A[ia];y=B[ib];d=x-y;ab=np.abs(d)
    den=np.linalg.norm(x,axis=1)*np.linalg.norm(y,axis=1)
    cos=np.divide((x*y).sum(axis=1),den,out=np.zeros(len(den),np.float32),where=den>0)
    return np.column_stack([ab.sum(axis=1),np.linalg.norm(d,axis=1),np.cbrt((ab**3).sum(axis=1)),ab.max(axis=1),
         1-cos,np.linalg.norm(d@white,axis=1),den>0]).astype(np.float32)
def pair_metric(A,B,ia,ib,rep,a):
    # A/B tuples = raw counts, TF-IDF, SVD. All distances on the original
    # row-aligned pairs, computed in bounded chunks.
    vals=[]
    for i in range(0,len(ia),8192):
        guard(a);x=ia[i:i+8192];y=ib[i:i+8192]
        vals.append(np.column_stack([sparse_dist(A[0],B[0],x,y),sparse_dist(A[1],B[1],x,y),
                                    dense_dist(A[2],B[2],x,y,rep['white'])]))
    return np.concatenate(vals) if vals else np.empty((0,23),np.float32)
METRICS=[f'{r}_{m}' for r in ('COUNT','TFIDF') for m in ('L1','L2','L3','LINF','COS','JACC','BOTH','OVERLAP')]+[f'SVD_{m}' for m in ('L1','L2','L3','LINF','COS','MAHAL','BOTH')]

ROUTES=('BINARY','COUNT','TFIDF','SVD32','SVD64','SVD128','MAHAL')
TIERS=('GOLD','SCREEN','PRATA99','PRATA98')
EXPS=('BASE_HGB','COUNT_HGB','TFIDF_HGB','RAW_MIX_HGB','SVD_HGB','SHAMAM_HGB','NO_IX_HGB','SHAMAM_SELECT_HGB','SHAMAM_RF','SHAMAM_ET','SHAMAM_LR','SHAMAM_ENS','SHAMAM_ARCHETYPE')
def lookup(ids,values):
    x=np.asarray(ids);values=np.asarray(values)
    i=np.searchsorted(x,values)
    match=(i<len(x))&(x[np.minimum(i,len(x)-1)]==values)
    return np.where(match,i,-1).astype(np.int32)
def old_pairs(db,freeze,uf,z,t,am):
    f,tar,base,vp=freeze['blocks'][uf][z]
    db.register('chosen_v5d',pd.DataFrame({'eid':t.eid}))
    extra=list(b.d.EXTRA);names=list(base)+['v3_present']+['v3_'+k for k in extra]
    b.t.safe_features(names)
    try:
        p=db.execute(f"""SELECT f.eid,f.ref,f.y,{','.join('f.'+k for k in base)},
            (v.ref IS NOT NULL)::INTEGER v3_present,
            {','.join(f'coalesce(try_cast(v.{k} AS DOUBLE),-1.) v3_{k}' for k in extra)}
            FROM {pq([f])} f JOIN chosen_v5d USING(eid)
            LEFT JOIN {pq([vp])} v ON f.eid=v.eid AND f.ref=v.ref
            ORDER BY f.eid,f.ref""").fetchdf()
    finally:db.unregister('chosen_v5d')
    ep=lookup(t.eid,p.eid);ar=lookup(am.id,p.ref)
    need((ep>=0).all(),'old target absent')
    keep=ar>=0
    p=p.loc[keep];ep=ep[keep];ar=ar[keep]
    need(np.array_equal(p.y.to_numpy(bool),t.known.to_numpy(bool)[ep]&(t.truth.to_numpy()[ep]==am.id.to_numpy()[ar])),'old label mismatch')
    key=ep.astype(np.int64)*len(am)+ar
    need(len(key)==len(np.unique(key)),'old duplicate pair')
    order=np.argsort(key)
    return key[order],np.nan_to_num(p[names].to_numpy(np.float32)[order],nan=-1,posinf=-1,neginf=-1),names,int((~keep).sum())
def hits(keys,n,truth,known,na):
    z=np.searchsorted(keys,np.arange(n,dtype=np.int64)*na+np.maximum(truth,0))
    if not len(keys):return np.zeros(n,bool)
    return known&(truth>=0)&(z<len(keys))&(keys[np.minimum(z,len(keys)-1)]==np.arange(n,dtype=np.int64)*na+np.maximum(truth,0))
def route_keys(rr,na):
    return np.concatenate([i*na+np.asarray(x,dtype=np.int64) for i,x in enumerate(rr)]) if len(rr) else np.empty(0,np.int64)
def route_summary(t,keys,truth,na,uf,z,kind,allpc=False):
    known=t.known.to_numpy(bool);h=hits(keys,len(t),truth,known,na)
    groups=[('ALL',np.arange(len(t)))]
    if allpc:
        groups += [(p,np.flatnonzero([p in x for x in t.pcdts])) for p in sorted(set().union(*map(set,t.pcdts)))]
    return [dict(uf=uf,scenario=z,route=kind,pcdt=p,groups=len(ix),known=int(known[ix].sum()),
                 hits=int(h[ix].sum()),recall=float(h[ix].sum()/max(1,known[ix].sum())),pairs=len(keys) if p=='ALL' else '') for p,ix in groups]
def pairs_for(a,db,folder,uf,z,reps,am,global_a,freeze,winners=None):
    t=db.execute('SELECT * FROM '+pq([folder/f'meta_{z}.parquet'])+' ORDER BY eid').fetchdf()
    t['scenario']=z;t['known']=t.known.astype(bool)
    t['pcdts']=t.cids.map(lambda x:tuple(sorted({b.o.CID_MAP[k] for k in x if k in b.o.CID_MAP})) if x is not None and not isinstance(x,float) else ())
    target=folder/f'targets_{z}.parquet';tm=meta_frame(db,target)
    need(len(t)==len(tm) and np.array_equal(t.eid,tm.id),'target order')
    truth=lookup(am.id,t.truth);known=t.known.to_numpy(bool)
    need((truth[known]>=0).all(),'truth reference absence')
    masked_ids=db.execute('SELECT id FROM '+pq([folder/f'mask_{z}.parquet'])).fetchall()
    masked=np.zeros(len(am),bool)
    if masked_ids:
        mi=lookup(am.id,[x[0] for x in masked_ids]);need((mi>=0).all(),'mask reference');masked[mi]=True
    need(not masked[truth[known]].any(),'known masked')
    old,ox,on,missing=old_pairs(db,freeze,uf,z,t,am)
    n=len(t);na=len(am);need(n>0 and na>0,'empty population')
    log('PAIR_RETRIEVAL_START',uf,z,n,na,'old',len(old),'old_excluded',missing)
    globt=transform(reps['ALL'],docs(db,target))
    with threadpool_limits(limits=a.ml_threads):
        rr,pools=retrieval(a,am,tm,*global_a,*globt,reps['ALL']['white'],masked,ROUTES,a.k)
    keys={r:np.sort(route_keys(rr[r],na)) for r in ROUTES};del rr
    rows=route_summary(t,old,truth,na,uf,z,'BASE')
    for r,k in keys.items():rows+=route_summary(t,k,truth,na,uf,z,r)
    # Same K for the new retrieval routes, legacy baseline retained in full.
    # Greedy union selection ONLY on FIT, frozen before looking at GATE/CAL.
    if winners is None:
        winners=[];current=old
        for family in (('BINARY','COUNT','TFIDF'),('SVD32','SVD64','SVD128','MAHAL')):
            r=max(family,key=lambda r:(int(hits(np.union1d(current,keys[r]),n,truth,known,na).sum()),-ROUTES.index(r)))
            winners.append(r);current=np.union1d(current,keys[r])
    union=old
    for r in winners:union=np.union1d(union,keys[r])
    for r in winners:rows+=route_summary(t,np.union1d(old,keys[r]),truth,na,uf,z,'BASE_PLUS_'+r,True)
    need(len(union)>0,'no pairs')
    rows+=route_summary(t,union,truth,na,uf,z,'UNION_'+ '+'.join(winners),True)
    ep=(union//na).astype(np.int32);ar=(union%na).astype(np.int32)
    need(not masked[ar].any(),'masked candidate in union')
    y=known[ep]&(ar==truth[ep])
    baseidx=np.searchsorted(old,union)
    present=(baseidx<len(old))&(old[np.minimum(baseidx,len(old)-1)]==union) if len(old) else np.zeros(len(union),bool)
    base=np.full((len(union),len(on)),-1,np.float32)
    base[present]=ox[baseidx[present]]
    del ox
    def val(df,col,ix):return df[col].to_numpy()[ix]
    def delta(col):return np.nan_to_num(np.abs(am[col].to_numpy(dtype=float,na_value=np.nan)[ar]-tm[col].to_numpy(dtype=float,na_value=np.nan)[ep]),nan=-1).astype(np.float32)
    gap=val(tm,'m0',ep).astype(float)-val(am,'m1',ar).astype(float)
    sx=(val(am,'sx',ar)==val(tm,'sx',ep))&np.isin(val(tm,'sx',ep),[1,2])
    birth=np.maximum(0,np.maximum(val(am,'blo',ar).astype(float)-val(tm,'bhi',ep).astype(float),val(tm,'blo',ep).astype(float)-val(am,'bhi',ar).astype(float)))
    birth=np.nan_to_num(birth,nan=999)
    extras=[gap,sx,birth,present,pools[ep],delta('peso'),delta('altura'),delta('qty'),val(am,'ne',ar),val(am,'totalne',ar),val(tm,'ne',ep)]
    en=['PAIR_gap','PAIR_sex','PAIR_birth_gap','PAIR_base','PAIR_pool','PAIR_peso_diff','PAIR_altura_diff','PAIR_qty_diff','PAIR_anc_ne','PAIR_anc_totalne','PAIR_tar_ne']
    for key,l,r in [('MUN','last_mun','first_mun'),('CNES','last_cnes','first_cnes')]:
        av=val(am,l,ar);tv=val(tm,r,ep)
        both=pd.notna(av)&pd.notna(tv);same=np.zeros(len(ar),bool);same[both]=av[both]==tv[both]
        extras.extend([both,same,both&~same]);en.extend([key+'_both',key+'_same',key+'_move'])
    votes=np.zeros(len(union),np.int8)
    for r in winners:
        h0=np.isin(union,keys[r]);extras.append(h0);en.append('ROUTE_'+r);votes+=h0
    extras.append(votes);en.append('ROUTE_votes')
    # Candidate metrics, per descriptor family. Never use truth or IDs in X.
    fm=[];names=[]
    with threadpool_limits(limits=a.ml_threads):
        fm.append(pair_metric(global_a,globt,ar,ep,reps['ALL'],a));names+=['ALL_'+x for x in METRICS]
        del globt
        unique=np.unique(ar);local=np.searchsorted(unique,ar).astype(np.int32)
        for fam in FAMILIES:
            guard(a);rep=reps[fam];log('PAIR_FAMILY',uf,z,fam,len(union))
            if rep is None:
                fm.append(np.zeros((len(union),len(METRICS)),np.float32))
            else:
                A=transform(rep,docs(db,folder/'anchors.parquet',fam,am.id.to_numpy()[unique]))
                B=transform(rep,docs(db,target,fam))
                need(A[0].shape[0]==len(unique) and B[0].shape[0]==n,'family vector grain')
                fm.append(pair_metric(A,B,local,ep,rep,a));del A,B
            names += [fam+'_'+m for m in METRICS];gc.collect()
    XX=np.column_stack([base,np.column_stack(extras).astype(np.float32),*fm])
    del base,fm
    names=['OLD_'+x for x in on]+en+names
    need(XX.shape==(len(union),len(names)) and np.isfinite(XX).all(),'pair features')
    log('PAIR_READY',uf,z,len(union),len(names),'positive',int(y.sum()),'routes',winners)
    return dict(X=XX,names=names,ep=ep,y=y,ar=ar,t=t,base=present,gap=gap,birth=birth,sx=sx,
                votes=votes,raw_mask=present|np.isin(union,keys[winners[0]]),latent_mask=present|np.isin(union,keys[winners[1]]),counts=np.bincount(ep,minlength=n),pool=pools,rows=rows,winners=winners)

def features(D,exp):
    n=D['names'];old=np.array([x.startswith('OLD_') for x in n])
    # Match identical candidate populations for representation ablations.
    # BASE control alone uses the original cached route.
    if exp=='BASE_HGB':return np.flatnonzero(old)
    if exp=='COUNT_HGB':return np.flatnonzero(~old&np.array(['_SVD_' not in x and '_TFIDF_' not in x and not x.startswith('ROUTE_') for x in n]))
    if exp=='TFIDF_HGB':return np.flatnonzero(~old&np.array(['_SVD_' not in x and '_COUNT_' not in x and not x.startswith('ROUTE_') for x in n]))
    if exp=='RAW_MIX_HGB':return np.flatnonzero(~old&np.array(['_SVD_' not in x and not x.startswith('ROUTE_') for x in n]))
    if exp=='SVD_HGB':return np.flatnonzero(~old&np.array(['_COUNT_' not in x and '_TFIDF_' not in x and not x.startswith('ROUTE_') for x in n]))
    if exp=='NO_IX_HGB':return np.flatnonzero(np.array([not x.startswith(('IX_','ALL_')) for x in n]))
    return np.arange(len(n))
def experiment_mask(D,exp):
    if exp=='BASE_HGB':return D['base']
    if exp in ('COUNT_HGB','TFIDF_HGB','RAW_MIX_HGB'):return D['raw_mask']
    if exp=='SVD_HGB':return D['latent_mask']
    return np.ones(len(D['y']),bool)
def cfs_greedy(X,y):
    # CFS-style forward selection on FIT pairs only. Point-biserial
    # relevance and absolute feature correlation penalize redundancy.
    r=np.random.default_rng(238)
    pos=np.flatnonzero(y);neg=np.flatnonzero(~y)
    ii=np.r_[r.choice(pos,min(len(pos),6000),replace=False),r.choice(neg,min(len(neg),24000),replace=False)]
    W=X[ii].astype(np.float64);std=W.std(axis=0)
    valid=np.flatnonzero((std>1e-9)&np.isfinite(std))
    if len(valid)<2:return valid
    W=W[:,valid];W=(W-W.mean(axis=0))/std[valid]
    yy=y[ii].astype(float);yy=(yy-yy.mean())/yy.std()
    relevance=np.abs(W.T@yy/len(yy))
    corr=np.abs(W.T@W/len(yy));np.fill_diagonal(corr,0)
    current=[];avail=np.ones(len(valid),bool);r_sum=0.;c_sum=0.;last=0.
    for _ in range(min(100,len(valid))):
        k=len(current)+1
        add=corr[current].sum(axis=0) if current else np.zeros(len(valid))
        merit=(r_sum+relevance)/np.sqrt(k+2*(c_sum+add))
        merit[~avail]=-1;j=int(np.argmax(merit))
        if len(current)>=12 and merit[j]<=last+1e-5:break
        last=float(merit[j]);current.append(j);avail[j]=False;r_sum+=float(relevance[j]);c_sum+=float(add[j])
    return valid[current]
def fit_rank(a,D,exp):
    sel=features(D,exp);mask=experiment_mask(D,exp)
    # Keep every positive, sample negatives deterministically to cap training.
    pos=np.flatnonzero(mask&D['y']);neg=np.flatnonzero(mask&~D['y'])
    rng=np.random.default_rng(221)
    if len(neg)>a.max_neg:neg=np.sort(rng.choice(neg,a.max_neg,replace=False))
    ix=np.sort(np.r_[pos,neg]);X=D['X'][np.ix_(ix,sel)];y=D['y'][ix]
    need(len(pos)>20 and len(neg)>20,'insufficient labelled pairs')
    if exp=='SHAMAM_SELECT_HGB':
        with threadpool_limits(limits=a.ml_threads):sub=cfs_greedy(X,y)
        need(len(sub)>0,'empty selected feature set')
        sel=sel[sub];X=X[:,sub]
    weights=np.where(y,1.,len(pos)/len(neg)).astype(np.float64)
    if exp.endswith('_RF'):m=RandomForestClassifier(n_estimators=120,max_depth=20,min_samples_leaf=5,max_features='sqrt',n_jobs=a.ml_threads,random_state=53)
    elif exp.endswith('_ET'):m=ExtraTreesClassifier(n_estimators=120,max_depth=22,min_samples_leaf=5,max_features='sqrt',n_jobs=a.ml_threads,random_state=53)
    elif exp.endswith('_LR'):
        sc=StandardScaler().fit(X);m=SGDClassifier(loss='log_loss',alpha=.0003,max_iter=35,random_state=53)
        with threadpool_limits(limits=a.ml_threads):m.fit(sc.transform(X),y,sample_weight=weights)
        return (sel,m,sc)
    elif exp.endswith('_ARCHETYPE'):
        # Supervised prototypes of positive / negative pair vectors. Train only.
        sc=StandardScaler().fit(X);Z=sc.transform(X)
        return (sel,{'positive':Z[y].mean(axis=0),'negative':Z[~y].mean(axis=0)},sc)
    else:m=HistGradientBoostingClassifier(max_iter=150,max_leaf_nodes=31,min_samples_leaf=45,learning_rate=.08,l2_regularization=4,early_stopping=False,random_state=53)
    with threadpool_limits(limits=a.ml_threads):m.fit(X,y,sample_weight=weights)
    return (sel,m,None)
def predict_rank(a,D,exp,obj):
    if exp=='SHAMAM_ENS':
        return np.mean([predict_rank(a,D,k,x) for k,x in obj.items()],axis=0)
    sel,m,sc=obj;p=np.empty(len(D['y']),np.float32)
    with threadpool_limits(limits=a.ml_threads):
        for lo in range(0,len(p),50000):
            guard(a);hi=min(lo+50000,len(p));X=D['X'][lo:hi,sel]
            if sc is not None:X=sc.transform(X)
            if isinstance(m,dict):
                # Relative Euclidean distance to pair archetypes, not a PID decision.
                d1=((X-m['positive'])**2).mean(axis=1);d0=((X-m['negative'])**2).mean(axis=1)
                p[lo:hi]=1/(1+np.exp(np.clip(6*(d1-d0),-50,50)))
            else:p[lo:hi]=m.predict_proba(X)[:,1]
    p[~experiment_mask(D,exp)]=-1
    return p
def top_table(D,p,exp=None):
    ep=D['ep'];n=len(D['t']);ix=np.flatnonzero(p>=0);order=ix[np.lexsort((D['ar'][ix],-p[ix],ep[ix]))];es=ep[order]
    first=np.r_[True,es[1:]!=es[:-1]] if len(es) else np.zeros(0,bool)
    lead=order[first];g=ep[lead];next0=np.flatnonzero(first)+1;next0=next0[next0<len(es)]
    next0=next0[es[next0]==es[next0-1]]
    score=np.zeros(n);second=np.zeros(n);score[g]=p[lead];second[es[next0]]=p[order[next0]]
    has=np.zeros(n,bool);has[g]=True;good=np.zeros(n,bool);good[g]=D['y'][lead]
    gap=np.full(n,-1.);gap[g]=D['gap'][lead];margin=score-second
    hard=np.zeros(n,bool);hard[g]=D['sx'][lead]&(D['birth'][lead]<=12)&(gap[g]>=0)&(gap[g]<=36)&(margin[g]>1e-9)
    clinical=np.zeros(n,bool);dual=np.zeros(n,bool);pool=np.zeros(n,bool)
    clinical[g]=(D['birth'][lead]<=2)&(D['X'][lead,D['names'].index('CLI_COUNT_OVERLAP')]>0)&(D['X'][lead,D['names'].index('MED_COUNT_OVERLAP')]>0)
    if exp in ('COUNT_HGB','TFIDF_HGB','RAW_MIX_HGB','SVD_HGB','BASE_HGB'):
        # For single-representation controls, no cross-route evidence.
        dual[g]=False
        pool[g]=np.bincount(ep[ix],minlength=n)[g]<=8
    else:
        dual[g]=D['base'][lead]&(D['votes'][lead]>0);pool[g]=D['counts'][g]<=8
    if exp in ('SVD_HGB','BASE_HGB'):clinical[:]=False
    # No implicit truncation; shortlist size is explicit. Strict policy is
    # evaluated at the same patient-level precision and prevalence criteria.
    return dict(gap=gap,score=score,margin=margin,hard=hard,good=good,clinical=clinical,dual=dual,pool=pool)

def policies(D,top,indices=None):
    if indices is None:indices=np.arange(len(D['t']))
    return {tier:{band:b.select_policy(D,top,top['score'],band,indices,tier) for band in b.BANDS} for tier in TIERS}
def quantify(D,top,ps,tier):
    mask=np.zeros(len(D['t']),bool)
    for p in ps[tier].values():mask |= b.apply(top,top['score'],p)
    return b.t.met(D['t'],mask,top['good'])
def policy_key(D,top,ps):
    m=quantify(D,top,ps,'GOLD');s=quantify(D,top,ps,'SCREEN')
    # GOLD only if union still satisfies the inherited gate.
    return (int(m['correct']) if m['strict_math'] else 0,int(s['correct']) if s['dev_screen'] else 0,
            float(s['projected_ppv_l95_05']),float(m['projected_ppv_l95_05']))
def fold_report(a,D,top,uf,exp):
    rows=[]
    for i,(tr,va) in enumerate(GroupKFold(5).split(np.zeros(len(D['t'])),groups=D['t'].truth)):
        guard(a);ps=policies(D,top,tr)
        for tier in TIERS:
            m=np.zeros(len(D['t']),bool)
            for p in ps[tier].values():m|=b.apply(top,top['score'],p)
            rows.append(dict(uf=uf,experiment=exp,fold=i,tier=tier,**b.t.met(D['t'].iloc[va],m[va],top['good'][va])))
    return rows

def worker(a,uf,lane):
    folder=BUNDLE/uf/lane;info=verify_bundle(folder,uf,lane)
    _,freeze=d5.bundle_verify(d5.BUNDLE)
    dest=b.safe_dir(a.output/lane);priv=b.safe_dir(dest/'private')
    fp=dict(bundle=sha(folder/'bundle.json'),code=a.code,uf=uf,lane=lane,k=a.k,max_neg=a.max_neg,packages=d5.versions())
    bind(dest/'manifest.json',fp)
    db=b.con(a,threads=a.sql_threads,memory=a.memory)
    import joblib
    fit,gate,cal=SCENARIOS[lane]
    def get_data(z):return b.load_file(priv/(z+'.joblib'),fp)
    def save_data(z,D):b.checkpoint_file(priv/(z+'.joblib'),D,fp)
    def checkpoint(z,D):
        save_data(z,D);v.save_tsv(dest/(z+'_candidatos.tsv'),D['rows'])
    try:
        # Fit vocabularies, IDF, SVD and covariance exclusively on FIT.
        reps=b.load_file(priv/'reps.joblib',fp)
        if reps is None:
            reps={};rr=[]
            for fam in ('ALL',*FAMILIES):
                guard(a)
                with threadpool_limits(limits=a.ml_threads):
                    rep=train_repr(docs(db,folder/f'targets_{fit}.parquet',None if fam=='ALL' else fam),128 if fam=='ALL' else 32,
                                   100000 if fam=='ALL' else 30000)
                reps[fam]=rep
                rr.append(dict(uf=uf,family=fam,vocabulary=len(rep['cv'].vocabulary_) if rep else 0,
                         components=rep['n'] if rep else 0,explained_variance=rep['explained'] if rep else 0))
                log('REP_FIT',uf,lane,rr[-1])
            need(reps['ALL'] is not None,'empty global representation')
            b.checkpoint_file(priv/'reps.joblib',reps,fp);v.save_tsv(dest/'representacoes.tsv',rr)
        am=meta_frame(db,folder/'anchors.parquet')
        need(len(am)>0,'empty anchors')
        # Materialize only missing pair blocks. Fit and gate before any CAL.
        ga=None
        def obtain(z,selected=None):
            nonlocal ga
            status(a,'V5D_PAIR_RUNNING',stage='PAIRS',scenario=z)
            D=get_data(z)
            if D is None:
                if ga is None:
                    guard(a);log('ANCHOR_VECTORIZE',uf,len(am))
                    with threadpool_limits(limits=a.ml_threads):ga=transform(reps['ALL'],docs(db,folder/'anchors.parquet'))
                    need(ga[0].shape[0]==len(am),'anchor vector order')
                D=pairs_for(a,db,folder,uf,z,reps,am,ga,freeze,selected);checkpoint(z,D)
            else:log('PAIR_REUSE',uf,z,len(D['y']))
            return D
        D=obtain(fit);selected=D['winners'];G=obtain(gate,selected)
        need(G['winners']==selected and D['names']==G['names'],'feature/route schema')
        ga=None;gc.collect()
        status(a,'V5D_MODEL_RUNNING',stage='RANK',uf=uf,lane=lane,selected_routes=selected,groups_fit=len(D['t']),groups_gate=len(G['t']),experiments_complete=0,experiments_planned=len(EXPS))
        gate_results=[];ranked=[];records={}
        for ex in EXPS:
            guard(a)
            path=priv/(ex+'_dev.joblib');record=b.load_file(path,fp)
            if record is None:
                log('MODEL_START',uf,lane,ex)
                start=time.monotonic()
                if ex=='SHAMAM_ENS':
                    model={k:b.load_file(priv/(k+'_model.joblib'),fp) for k in ('SHAMAM_HGB','SHAMAM_RF','SHAMAM_ET')}
                    need(all(x is not None for x in model.values()),'ensemble components')
                else:
                    model=b.load_file(priv/(ex+'_model.joblib'),fp)
                    if model is None:model=fit_rank(a,D,ex);b.checkpoint_file(priv/(ex+'_model.joblib'),model,fp)
                if ex!='SHAMAM_ENS':
                    v.save_tsv(dest/(ex+'_atributos.tsv'),[dict(experiment=ex,feature=D['names'][int(i)]) for i in model[0]])
                top=top_table(G,predict_rank(a,G,ex,model),ex)
                ps=policies(G,top)
                met,_=b.evaluation(uf,ex,'GATE_DEV',G,top,top['score'],ps)
                record=dict(policies=ps,key=policy_key(G,top,ps),metrics=met,minutes=round((time.monotonic()-start)/60,2))
                b.checkpoint_file(path,record,fp)
                del model,top;gc.collect()
            gate_results.extend(record['metrics']);ranked.append(dict(experiment=ex,rank_key=list(record['key']),minutes=record['minutes']))
            records[ex]=record
            v.save_tsv(dest/'metricas_gate.tsv',gate_results);v.save_tsv(dest/'ranking.tsv',[dict(uf=uf,experiment=x['experiment'],gold_correct=x['rank_key'][0],screen_correct=x['rank_key'][1],screen_bound05=x['rank_key'][2],gold_bound05=x['rank_key'][3],minutes=x['minutes']) for x in ranked])
            status(a,'V5D_MODEL_RUNNING',experiments_complete=len(ranked),last_experiment=ex)
            log('MODEL_DONE',uf,ex,record['key'],record['minutes'])
        # Freeze DEV selection before opening CAL. Compare winner and the
        # cached baseline; second model is diagnostic only, no CAL re-selection.
        order=sorted(records,key=lambda e:(records[e]['key'],-EXPS.index(e)),reverse=True)
        chosen=list(dict.fromkeys([order[0],'BASE_HGB',order[1]]))
        frozen=dict(uf=uf,lane=lane,selected_routes=selected,winner=order[0],comparators=chosen,
                    policies={x:records[x]['policies'] for x in chosen},criterion='GATE_ONLY_GOLD_THEN_SCREEN_THEN_BOUND',test_consumed=False)
        bind(dest/'freeze_dev.json',frozen)
        def load_model(ex):
            if ex=='SHAMAM_ENS':return {k:b.load_file(priv/(k+'_model.joblib'),fp) for k in ('SHAMAM_HGB','SHAMAM_RF','SHAMAM_ET')}
            return b.load_file(priv/(ex+'_model.joblib'),fp)
        top=top_table(G,predict_rank(a,G,order[0],load_model(order[0])),order[0])
        v.save_tsv(dest/'folds.tsv',fold_report(a,G,top,uf,order[0]))
        del G,D,top;gc.collect()
        status(a,'V5D_CAL_RUNNING',stage='CAL',winner=order[0],comparators=chosen)
        A=obtain(cal,selected);ga=None;gc.collect()
        met=[];pc=[];selection=[]
        for ex in chosen:
            guard(a);top=top_table(A,predict_rank(a,A,ex,load_model(ex)),ex)
            r,p=b.evaluation(uf,ex,'CAL_DEV',A,top,top['score'],records[ex]['policies'])
            met.extend(r);pc.extend(p)
            for tier in TIERS:
                for band,ps in records[ex]['policies'][tier].items():
                    selection.append(dict(uf=uf,experiment=ex,tier=tier,band=band,policy=json.dumps(ps,sort_keys=True)))
            v.save_tsv(dest/'metricas.tsv',met);v.save_tsv(dest/'pcdt.tsv',pc);v.save_tsv(dest/'seletores.tsv',selection)
            log('CAL_DONE',uf,ex,quantify(A,top,records[ex]['policies'],'GOLD')['correct'],quantify(A,top,records[ex]['policies'],'SCREEN')['correct'])
        summary=[r for r in met if r['scenario']=='ALL' and r['band']=='UNION']
        status(a,'V5D_COMPLETE',stage='COMPLETE',winner=order[0],metrics=summary,groups_cal=len(A['t']),
               selected_routes=selected,warning='DEV exposed, no independent homologation or PID assignments. Five folds recalibrate thresholds with FIT ranker frozen.')
    finally:db.close()

def pack(a):
    # Explicit aggregate allowlist; no joblib, microdata, token lists, IDs,
    # model cache, source paths or traces. Each exported file <=10 MB.
    paths=[]
    if (a.output/'status.json').exists():paths.append(a.output/'status.json')
    for lane in SCENARIOS:
        d=a.output/lane
        for name in (*(ex+'_atributos.tsv' for ex in EXPS),'representacoes.tsv','ranking.tsv','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv','folds.tsv','freeze_dev.json',*(z+'_candidatos.tsv' for z in SCENARIOS[lane])):
            p=d/name
            if p.is_file() and p.stat().st_size<=10*1024**2:paths.append(p)
        for name in ('amostragem.tsv','campos_nativos.tsv'):
            p=BUNDLE/a.uf/lane/name
            if p.is_file() and p.stat().st_size<=10*1024**2:paths.append(p)
    need(paths,'no aggregate output')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p in paths:
            arc=str(p.relative_to(a.output)) if p.is_relative_to(a.output) else 'bundle/'+str(p.relative_to(BUNDLE/a.uf))
            tar.add(p,arcname=arc,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive,len(paths))

def selftest(a):
    # Deterministic sparse algebra / retrieval / rank-label tests; real parquet
    # schema is additionally asserted by prepare. No production imports.
    a.fixture=True
    corpus=[['CLI|A','MED|X','IX|A>X'],['CLI|A','MED|X'],['CLI|B','MED|Y'],['CLI|B','MED|Y','IX|B>Y'],
            ['CLI|A','TER|Z'],['CLI|B','TER|Z']]
    rep=train_repr(iter(corpus),3);need(rep is not None,'test rep')
    X,W,Z=transform(rep,iter(corpus));need('CAL_ONLY' not in rep['cv'].vocabulary_,'fit vocabulary')
    xx=pair_metric((X,W,Z),(X,W,Z),np.array([0,0,2]),np.array([0,2,3]),rep,a)
    need(xx.shape==(3,23) and np.allclose(xx[0,[0,1,2,3,4,5,8,9,10,11,12,13,16,17,18,19,20,21]],0,atol=1e-5),'identical distances')
    need(xx[1,0]>0 and xx[1,5]>.9,'raw distance')
    am=pd.DataFrame(dict(id=['a','b','c','d','e','f'],sx=[1]*6,blo=[24000]*6,bhi=[24012]*6,m1=[24200]*6))
    tm=am.copy();tm['m0']=24212
    routes,pools=retrieval(a,am,tm,X,W,Z,X,W,Z,rep['white'],np.array([False,True,False,False,False,False]),ROUTES,3)
    need(all(1 not in y for r in routes.values() for y in r) and (pools==5).all(),'mask exclusion')
    # Validate real DuckDB syntax on synthetic native rows (no protected data).
    import duckdb
    db=duckdb.connect()
    try:
        db.execute("CREATE TABLE native_test(ap_cidpri VARCHAR,ap_cidsec VARCHAR,ap_pripal VARCHAR,am_peso DOUBLE,ap_dtinic VARCHAR,am_transpl VARCHAR)").fetchall()
        db.execute("INSERT INTO native_test VALUES ('M050','E119','0601',72.5,'20200101','0')").fetchall()
        av=cols(db,[]) if False else {'ap_cidpri','ap_cidsec','ap_pripal','am_peso','ap_dtinic','am_transpl'}
        x=db.execute('SELECT '+native_expr(av,'202002')+' FROM native_test r').fetchall()[0][0]
        need(any(s.startswith('IX|CID_CID=') for s in x) and 'CLI|am_transpl=0' in x,'native dummies')
        x=db.execute("SELECT "+pair_list('cids','cids','CID_CID_EP',True)+" FROM (SELECT ['A','B','C']::VARCHAR[] cids) e").fetchall()[0][0]
        need(len(x)==3,'co-occurrence SQL')
    finally:db.close()
    yy=np.repeat([False,True],100);xx=np.column_stack([yy,yy,np.arange(200)%4,np.ones(200)]).astype(np.float32)
    ix=cfs_greedy(xx,yy);need(0 in ix or 1 in ix,'CFS relevance')
    need(3 not in ix,'CFS constant')
    log('SELFTEST_OK V5D: sparse distances, SVD, masked retrieval, native dummies and interactions')

def main():
    os.umask(0o077)
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('prepare','worker','pack','self-test'))
    p.add_argument('--uf',choices=('GO','SP'),default='SP');p.add_argument('--lane',choices=tuple(SCENARIOS),default='LONG')
    p.add_argument('--output',type=Path);p.add_argument('--cache',type=Path);p.add_argument('--archive',type=Path)
    p.add_argument('--budget-min',type=int,default=480);p.add_argument('--memory',default='16GB')
    p.add_argument('--sql-threads',type=int,default=2);p.add_argument('--ml-threads',type=int,default=6)
    p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-rss-gib',type=int,default=23)
    p.add_argument('--max-cache-gib',type=int,default=160);p.add_argument('--k',type=int,default=32)
    p.add_argument('--fit-groups',type=int,default=12000);p.add_argument('--gate-groups',type=int,default=12000)
    p.add_argument('--cal-groups',type=int,default=18000);p.add_argument('--max-neg',type=int,default=300000)
    a=p.parse_args();a.code=sha(__file__);a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={}
    a.caps=dict(FIT=a.fit_groups,GATE=a.gate_groups,CAL=a.cal_groups)
    need(16<=a.k<=64 and all(500<=n<=50000 for n in a.caps.values()),'invalid caps')
    if a.mode=='self-test':
        import tempfile
        with tempfile.TemporaryDirectory() as td:a.cache=Path(td);selftest(a)
        return
    need(sha(b.__file__)==PIN_B and sha(d5.__file__)==PIN_D,'pinned V5B dependencies')
    a.output=b.safe_dir(a.output or (OUT/a.uf if a.uf=='SP' else PIPE))
    a.cache=b.safe_dir(a.cache or Path('/var/tmp')/('erlen_v5d_cache_'+str(os.getuid())+'_'+a.uf))
    if a.mode=='pack':need(a.archive is not None,'archive path');pack(a);return
    with contextlib.ExitStack() as stack:
        d5.lock(stack,a.output,True)
        if a.mode=='prepare':d5.lock(stack,b.safe_dir(BUNDLE/a.uf),True)
        try:
            status(a,'V5D_PREPARING' if a.mode=='prepare' else 'V5D_RUNNING',uf=a.uf,lane=a.lane)
            if a.mode=='prepare':prepare(a,a.uf,a.lane);status(a,'V5D_BUNDLE_READY',stage='PREPARED')
            else:worker(a,a.uf,a.lane)
        except (b.Budget,KeyboardInterrupt) as e:
            status(a,'V5D_BUDGET_STOP',reason=type(e).__name__);raise SystemExit(75)
        except Exception as e:
            status(a,'V5D_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
