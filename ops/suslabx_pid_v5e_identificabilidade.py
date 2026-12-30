#!/usr/bin/env python3
"""V5E: census of existing AM ledger, PA administrative recoverability,
and supervised FS + explicit no-match evaluation on existing DEV numeric pairs.
Never update production; never read independent TEST labels; no raw export.
A group PPV bound is NOT an individual PID posterior or cluster purity.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse, contextlib, csv, fcntl, gc, hashlib, json, math, re, shutil, tarfile, time
from pathlib import Path
from collections import defaultdict
import duckdb
import numpy as np
import pandas as pd
from scipy.stats import beta
from scipy.special import expit
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits

ROOT=Path('/dados/abertos/suslabx/state/identity')
A5=ROOT/'pid_v5a_20261226'; B5=ROOT/'pid_v5b_20261227'
POL={'GO':('BASELINE','HGB_LAT32__ADD__SCREEN','PC_LOCAL__ADD__PRATA99'),
     'SP':('HGB_FULL__VETO__VETO_50','ET_OPEN__ADD__SCREEN','ENS_RAW__ADD__PRATA99')}
PRIORS=(.01,.02,.05,.1,.2,.5,.8)
FIELDS=('sex_match','birth_gap','gap_months','cep_overlap_n','last_meds_j','last_cids_j','meds_j','cids_j',
        'mun_j','cnes_j','base_present','cep_present','v3_present')
RAW_FIELDS=('ap_idade','ap_sexo','ap_munpcn','ap_coduni','ap_cidpri','ap_cidsec','ap_pripal','ap_ceppcn','ap_racacor','am_peso','am_altura','ap_qtdapr')
RAW_PATTERN='[0-9âäÇüé'+chr(127)+'|{}~]{15}'
UF_CODES={'GO':'52','SP':'35'}
MIN=400

def need(cond,msg):
    if not cond:raise RuntimeError(msg)
def log(*x):print(time.strftime('%Y-%m-%d %H:%M:%S'),*x,flush=True)
def read(p):return json.loads(Path(p).read_text())
def sha(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for x in iter(lambda:f.read(1<<20),b''):h.update(x)
    return h.hexdigest()
def stat(p):
    p=Path(p);s=p.stat();return [str(p),s.st_size,s.st_mtime_ns]
def check(stats):
    for x in stats:need(stat(x[0])==x,'changed source '+str(x[0]))
def atomic(p,obj):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    x=p.with_suffix('.tmp');x.write_text(json.dumps(obj,indent=2,sort_keys=True,allow_nan=False)+'\n');os.replace(x,p)
def bind(p,obj):
    if p.exists():need(read(p)==obj,'manifest mismatch; do not overwrite '+str(p))
    else:atomic(p,obj)
def q(x):return "'"+str(x).replace("'","''")+"'"
def pq(paths):return 'read_parquet(['+','.join(q(p) for p in paths)+'],hive_partitioning=false,union_by_name=true)'
def col(x):return '"'+x.replace('"','""')+'"'
def rows(db,sql):
    c=db.execute(sql);n=[x[0] for x in c.description];return [dict(zip(n,z)) for z in c.fetchall()]
def tsv(p,r):
    p=Path(p);tmp=p.with_suffix('.tmp')
    if isinstance(r,pd.DataFrame):r.to_csv(tmp,sep='\t',index=False)
    else:
        with tmp.open('w',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(r[0]) if r else ['status'],delimiter='\t');w.writeheader();w.writerows(r)
    os.replace(tmp,p)
def copy(db,p,sql):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700);tmp=p.with_suffix('.tmp.parquet')
    if tmp.exists():tmp.unlink()
    db.execute(f'COPY ({sql}) TO {q(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)').fetchall();os.replace(tmp,p)
def status(a,s,**kw):
    a.progress.update(kw);atomic(a.output/'status.json',dict(status=s,scope=a.mode,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
       production_assignments=0,test_consumed=False,independent_test_required=True,**a.progress))
class Stop(Exception):pass
def guard(a):
    if time.monotonic()-a.start>=a.budget_min*60:raise Stop('budget')
    if a.mode=='self-test':return
    av=int(next(z.split()[1] for z in Path('/proc/meminfo').read_text().splitlines() if z.startswith('MemAvailable:')))/1048576
    rss=int(next(z.split()[1] for z in Path('/proc/self/status').read_text().splitlines() if z.startswith('VmRSS:')))/1048576
    if av<5 or rss>a.max_rss_gib:raise Stop('memory')
    if shutil.disk_usage(a.output).free<120*10**9:raise Stop('NVMe headroom')
    for p in Path('/sys/class/hwmon').glob('hwmon*'):
        try:
            name=(p/'name').read_text().strip()
            if name not in ('k10temp','nvme'):continue
            for t in p.glob('temp*_input'):
                label=t.with_name(t.name.replace('_input','_label'))
                if label.exists() and label.read_text().strip() not in ('Tctl','Composite'):continue
                if name=='k10temp' and int(t.read_text())>=(82000 if a.mode=='dev' else 87000):raise Stop('CPU temperature')
                if name=='nvme' and int(t.read_text())>=73000:raise Stop('NVMe temperature')
        except OSError:pass
def con(a):
    db=duckdb.connect();p=a.output/'spill';p.mkdir(exist_ok=True,mode=0o700)
    for s in [f'SET threads={a.sql_threads}',f'SET memory_limit={q(a.memory)}',"SET preserve_insertion_order=false",
              f'SET temp_directory={q(p)}',"SET max_temp_directory_size='60GB'"]:db.execute(s).fetchall()
    return db
def safe_dir(p):
    p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(not p.is_symlink() and p.stat().st_uid==os.getuid() and not p.stat().st_mode&0o077,'private output');return p
def describe(db,rel):return {x[0].lower() for x in db.execute('DESCRIBE SELECT * FROM '+rel).fetchall()}

# ----- confidence and exact statistical bounds -----
def cp(k,n,lower):
    if not n:return 0. if lower else 1.
    if lower:return float(beta.ppf(.0125,k,n-k+1)) if k else 0.
    return float(beta.ppf(.9875,k+1,n-k)) if k<n else 1.
def metric(known,reason,good,accept):
    kn=np.asarray(known,bool);na=reason=='NATURAL';ma=reason=='MASKED';good=np.asarray(good,bool);acc=np.asarray(accept,bool)
    need(np.all(kn|na|ma) and not np.any(good&~kn),'label contract')
    nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    ck,wk,wn,wm=map(int,((acc&kn&good).sum(),(acc&kn&~good).sum(),(acc&na).sum(),(acc&ma).sum()))
    n=ck+wk+wn+wm;r=ck/nk if nk else 0.;w=wk/nk if nk else 1.
    f=max(wn/nn if nn else 1.,wm/nm if nm else 1.)
    rl=cp(ck,nk,True);wh=cp(wk,nk,False);fu=max(cp(wn,nn,False),cp(wm,nm,False))
    p=ck/n if n else 0.;z=1.959963984540054
    lo=max(0.,(p+z*z/(2*n)-z*math.sqrt(p*(1-p)/n+z*z/(4*n*n)))/(1+z*z/n)) if n else 0.
    out=dict(groups=len(kn),known=nk,natural_unknown=nn,masked_unknown=nm,accepted=n,correct=ck,wrong_known=wk,wrong_natural=wn,wrong_masked=wm,
             precision=p,ci95_lower=lo,recall=r,false_unknown_rate=f,recall_lower=rl,wrong_known_upper=wh,false_unknown_upper=fu)
    for pi in PRIORS:
        key=f'{round(pi*100):02d}'
        d=pi*(r+w)+(1-pi)*f;dl=pi*(rl+wh)+(1-pi)*fu
        out['ppv_'+key]=pi*r/d if d and min(nk,nn,nm)>0 else 0.
        out['ppv_l95_'+key]=pi*rl/dl if dl else 0.
    out['gold_math']=bool(n>=MIN and min(nk,nn,nm)>=MIN and p>=.995 and lo>=.99 and out['ppv_l95_05']>=.99)
    return out
def adequate(r):
    return min(int(r[x]) for x in ('accepted','known','natural_unknown','masked_unknown'))>=MIN
def read_evidence(uf):
    df=pd.read_csv(A5/f'{uf}_validacao_v4u_pcdt.tsv',sep='\t')
    # No TEST rows are selected; only explicitly exposed audit/cal strata.
    df=df[(df.phase=='AUDIT_DEV')&df.scenario.isin(['CAL','LATE_CAL'])&df.policy_id.isin(POL[uf])].copy()
    rr=[]
    for _,r in df.iterrows():
        if not adequate(r):continue
        rr.append(dict(uf=uf,scenario='LATE' if r.scenario=='LATE_CAL' else 'CAL',pcdt=str(r.pcdt),policy=str(r.policy_id),
                       groups=int(r.groups),accepted=int(r.accepted),known=int(r.known),natural=int(r.natural_unknown),masked=int(r.masked_unknown),
                       q_dev05=float(r.projected_ppv_l95_05),q_dev20=float(r.projected_ppv_l95_20),precision_dev=float(r.precision)))
    return rr

def prediction_inventory(a,uf,db):
    ai=A5/'private/inference'/uf;bi=B5/'private/inference'/uf
    am=read(ai/'manifest.json');iv=read(ai/'private/target_inventory.json');check(iv['artifacts'])
    old_status=read(A5/'status.json');need(old_status['test_consumed'] is False and old_status['production_assignments']==0,'V5A scope')
    expected=POL[uf];need(tuple(z['id'] for z in am['policies'])==expected,'policy mismatch')
    use_b=False;bm={}
    if uf=='SP' and (bi/'manifest.json').exists():
        bstat=read(B5/'status.json');bp=bstat['phases']['SP_INDEX']
        need(bstat['test_consumed'] is False and bstat['production_assignments']==0,'V5B scope')
        need(read(B5/'manifest.json')['v5a_manifest']==sha(A5/'manifest.json'),'V5B parent mismatch')
        need(len(bp.get('benchmark',[]))>=2 and all(x['pass_equivalence'] for x in bp['benchmark']),'V5B exact replay not proven')
        bm=read(bi/'manifest.json')
        for k in ('uf','plans','policies','frozen','held','policy_manifest','model_markers','chunk'):need(am[k]==bm[k],'V5B changed '+k)
        need(sorted(am['sources'])==sorted(bm['sources']),'V5B sources changed')
        use_b=True
    entries=[];paths=[];samplepaths=[];parts=[]
    for sp in iv['samples']:
        guard(a);name=sp['name'];samplepaths.append(sp['path'])
        for rr,man,tag in [(ai,am,'V5A')]+([(bi,bm,'V5B')] if use_b else []):
            p=rr/'private/blocks'/name/'predictions.parquet';mark=p.parent/'prediction.json'
            if not mark.exists():continue
            r=read(mark);fp=r['fingerprint'];check(r['files'])
            # V5B replays old blocks for benchmark; take V5A preferentially.
            need(fp['manifest']==sha(rr/'manifest.json') and fp['sample']==stat(sp['path']) and fp['profile']==stat(sp['profile']) and fp['policies']==man['policies'],'prediction provenance '+name)
            need(stat(p) in r['files'],'prediction artifact')
            # Verify exact row set and label-free sample; no identity labels read.
            x=db.execute(f"""SELECT count(*),count(DISTINCT p.eid),count(*) FILTER(WHERE p.eid IS NULL OR s.eid IS NULL OR s.ref IS DISTINCT FROM 'UNLABELLED_V5A:'||s.eid)
                    FROM {pq([p])} p FULL OUTER JOIN {pq([sp['path']])} s USING(eid)""").fetchone()
            need(x==(sp['groups'],sp['groups'],0),'sample/prediction mismatch '+name)
            paths.append(p);parts.append(f"SELECT *,{q(tag)} AS pred_source,{q(sp['scenario'])} AS scenario,{q(r.get('hotfix_reason',''))} AS skip_reason FROM {pq([p])}")
            entries.append(dict(uf=uf,block=name,groups=sp['groups'],source=tag,skip_reason=r.get('hotfix_reason','')));break
        else:entries.append(dict(uf=uf,block=name,groups=sp['groups'],source='PENDING',skip_reason=''))
    need(parts,'no prediction blocks')
    # One read per source family; union list may contain hundreds of blocks.
    db.execute('CREATE OR REPLACE TEMP TABLE predicted AS '+' UNION ALL '.join(parts[:24])).fetchall()
    for i in range(24,len(parts),24):
        guard(a);db.execute('INSERT INTO predicted '+' UNION ALL '.join(parts[i:i+24])).fetchall()
    x=db.execute('SELECT count(*),count(DISTINCT eid) FROM predicted').fetchone()
    need(x[0]==x[1] and x[0]==sum(z['groups'] for z in entries if z['source']!='PENDING'),'prediction duplicates')
    elig=ai/'private/eligible.parquet';need(db.execute(f'SELECT count(*) FROM predicted ANTI JOIN {pq([elig])} USING(eid)').fetchone()[0]==0,'outside eligible')
    db.execute(f'CREATE OR REPLACE TEMP VIEW eligible AS SELECT * FROM {pq([elig])}').fetchall()
    # G only where an existing complete, audited experimental cluster cache exists.
    g=ai/'private/clusters.parquet';gm=ai/'private/clusters.json'
    db.execute('CREATE OR REPLACE TEMP TABLE gmap(eid VARCHAR,gpid VARCHAR)').fetchall()
    if uf=='GO' and gm.exists():
        z=read(gm);check(z['files']);need(stat(g) in z['files'] and z['fingerprint']['manifest']==sha(ai/'manifest.json'),'cluster provenance')
        db.execute(f'INSERT INTO gmap SELECT eid,gpid FROM {pq([g])}').fetchall()
        x=db.execute('SELECT count(*),count(DISTINCT eid) FROM gmap').fetchone();need(x[0]==x[1],'cluster duplicate')
    return entries

def raw_union(db,files,root,fields):
    parts=[]
    for f,_,_ in files:
        p=Path(f);need(p.is_relative_to(root),'outside native root')
        av=describe(db,pq([p]));src=f'read_parquet({q(p)},hive_partitioning=false,file_row_number=true)'
        expr=[(f'trim(CAST({col(k)} AS VARCHAR))' if k in av else 'NULL::VARCHAR')+' AS '+col(k) for k in fields]
        parts.append('SELECT '+','.join(expr+[q(str(p.relative_to(root)))+' AS source_file','file_row_number::BIGINT AS source_row'])+' FROM '+src)
    return ' UNION ALL '.join(parts)
def validcode(k):
    return f"CASE WHEN regexp_full_match(trim({k}),'[0-9]{{1,10}}') THEN lpad(trim({k}),10,'0') END"
def counts_sql(src):
    return f"""SELECT uf,competencia,pcdt,grupo_procedimento,count(*) registros,
       count(*) FILTER(WHERE classe_base='ORIGINAL') originais,
       count(*) FILTER(WHERE classe_base='C') recuperados_c,
       count(*) FILTER(WHERE classe_base IN ('S','U')) sem_ref_base,
       count(*) FILTER(WHERE ausente) cnspcn_ausente,
       count(*) FILTER(WHERE status_modelo='PENDENTE') pendentes,
       count(*) FILTER(WHERE status_modelo='FORA_JANELA') fora_janela,
       count(*) FILTER(WHERE status_modelo='CONFLITO') conflitos,
       count(*) FILTER(WHERE classe_sombra='M') candidatos_m,
       count(*) FILTER(WHERE classe_sombra='G') grupos_g_registros,
       count(*) FILTER(WHERE classe_sombra='S') episodios_s_registros,
       count(*) FILTER(WHERE classe_sombra='U') isolados_u_registros,
       count(*) FILTER(WHERE pid_screen IS NOT NULL AND classe_base IN ('S','U')) candidatos_screen,
       count(*) FILTER(WHERE pid_prata IS NOT NULL AND classe_base IN ('S','U')) candidatos_prata,
       count(*) FILTER(WHERE classe_sombra='M' AND q_vpp_dev05>.95) m_q95_dev,
       count(*) FILTER(WHERE classe_sombra='M' AND q_vpp_dev05>=.99) m_q99_dev,
       count(*) FILTER(WHERE status_modelo NOT IN ('CONFLITO','FORA_JANELA','PENDENTE','NAO_ELEGIVEL','BASE_ADMIN') AND coalesce(greatest(q_vpp_dev05,q_screen_dev05,q_prata_dev05),0)>.95) candidatos_q95_dev05,
       count(*) FILTER(WHERE status_modelo NOT IN ('CONFLITO','FORA_JANELA','PENDENTE','NAO_ELEGIVEL','BASE_ADMIN') AND coalesce(greatest(q_vpp_dev20,q_screen_dev20,q_prata_dev20),0)>.95) candidatos_q95_dev20,
       count(*) FILTER(WHERE p_vinculo IS NOT NULL AND p_pureza_cluster IS NOT NULL) probabilidade_avaliada,
       count(*) FILTER(WHERE p_vinculo>.95 AND p_pureza_cluster>.95) homologados_p95
       FROM {src} GROUP BY ALL ORDER BY 1,2,3,4"""
def audit_partition(a,db,uf,p,root,ev):
    comp=p.parent.name;mark=p.parent/'done.json';r=read(mark);check(r['files']);need(stat(p) in r['files'],'base artifact')
    dest=a.output/'private'/'partitions'/uf/comp;dest.mkdir(parents=True,exist_ok=True,mode=0o700)
    marker=dest/'done.json';fp=dict(base=stat(p),base_marker=sha(mark),manifest=sha(a.output/'manifest.json'))
    if marker.exists():
        j=read(marker);need(j['fingerprint']==fp,'partition checkpoint mismatch');check(j['files']);return j
    raw=r['fingerprint']['sources'];check(raw)
    # Raw attributes only on recent partitions. This is a label-free census,
    # not a model selection against protected identities.
    recent=comp>='202401'
    db.execute('CREATE OR REPLACE TEMP VIEW base AS SELECT * FROM '+pq([p])).fetchall()
    if recent:
        db.execute('CREATE OR REPLACE TEMP TABLE native_attrs AS '+raw_union(db,raw,root,RAW_FIELDS)).fetchall()
        nr,nd=db.execute('SELECT count(*),count(DISTINCT (source_file,source_row)) FROM native_attrs').fetchone()
        nbase=db.execute('SELECT count(*) FROM base').fetchone()[0];need(nr==nd==nbase,'raw/base count')
        need(db.execute('SELECT count(*) FROM base ANTI JOIN native_attrs USING(source_file,source_row)').fetchone()[0]==0,'native physical key mismatch')
        proc=f"coalesce(left({validcode('a.ap_pripal')},4),'SEM_PROC')"
        join='LEFT JOIN native_attrs a USING(source_file,source_row)'
    else:proc=q('AM_HIST_SEM_RECLASS_PROC');join=''
    # A row has one immutable base PID, and optionally distinct candidates.
    # Conflicting policies do not produce a merged experimental PID.
    db.execute(f"""CREATE OR REPLACE TEMP TABLE joined AS SELECT b.*,{proc} grupo_procedimento,
          CASE WHEN b.classe_base IN ('ORIGINAL','C') THEN 'BASE_ADMIN'
            WHEN e.eid IS NULL THEN 'NAO_ELEGIVEL' WHEN x.eid IS NULL THEN 'PENDENTE'
            WHEN x.skip_reason<>'' THEN 'FORA_JANELA' WHEN x.conflict OR
             (x.m_ref IS NOT NULL AND x.screen_ref IS NOT NULL AND x.m_ref<>x.screen_ref) OR
             (x.m_ref IS NOT NULL AND x.prata_ref IS NOT NULL AND x.m_ref<>x.prata_ref) OR
             (x.screen_ref IS NOT NULL AND x.prata_ref IS NOT NULL AND x.screen_ref<>x.prata_ref) THEN 'CONFLITO'
            WHEN x.m_ref IS NOT NULL THEN 'M_EXPERIMENTAL'
            WHEN g.gpid IS NOT NULL THEN 'G_EXPERIMENTAL' ELSE 'ABSTENCAO' END status_modelo,
          CASE WHEN x.m_ref IS NOT NULL AND b.classe_base IN ('S','U') THEN 'R_'||x.m_ref END pid_m,
          CASE WHEN x.screen_ref IS NOT NULL AND b.classe_base IN ('S','U') THEN 'R_'||x.screen_ref END pid_screen,
          CASE WHEN x.prata_ref IS NOT NULL AND b.classe_base IN ('S','U') THEN 'R_'||x.prata_ref END pid_prata,
          g.gpid pid_g,x.m_score score_m,x.m_margin margem_m,x.screen_score score_screen,x.prata_score score_prata,
          x.pred_source,e.scenario,
          CASE WHEN e.scenario IN ('LATE','CAL') THEN e.scenario END evidence_scenario
          FROM base b {join} LEFT JOIN eligible e ON b.eid=e.eid LEFT JOIN predicted x ON b.eid=x.eid LEFT JOIN gmap g ON b.eid=g.eid""").fetchall()
    # Dev PPV bound ONLY for matching exact policy, UF, PCDT and scenario.
    db.execute(f"""CREATE OR REPLACE TEMP TABLE ledger AS SELECT j.*,
          CASE WHEN status_modelo='M_EXPERIMENTAL' THEN 'M' WHEN status_modelo='G_EXPERIMENTAL' THEN 'G' ELSE classe_base END classe_sombra,
          CASE WHEN status_modelo='M_EXPERIMENTAL' THEN pid_m WHEN status_modelo='G_EXPERIMENTAL' THEN pid_g ELSE pid_base END pid_sombra,
          CASE WHEN status_modelo='M_EXPERIMENTAL' THEN ev.q_dev05 END q_vpp_dev05,
          CASE WHEN status_modelo='M_EXPERIMENTAL' THEN ev.q_dev20 END q_vpp_dev20,
          CASE WHEN pid_screen IS NOT NULL AND status_modelo NOT IN ('CONFLITO','BASE_ADMIN') THEN es.q_dev05 END q_screen_dev05,
          CASE WHEN pid_screen IS NOT NULL AND status_modelo NOT IN ('CONFLITO','BASE_ADMIN') THEN es.q_dev20 END q_screen_dev20,
          CASE WHEN pid_prata IS NOT NULL AND status_modelo NOT IN ('CONFLITO','BASE_ADMIN') THEN ep.q_dev05 END q_prata_dev05,
          CASE WHEN pid_prata IS NOT NULL AND status_modelo NOT IN ('CONFLITO','BASE_ADMIN') THEN ep.q_dev20 END q_prata_dev20,
          NULL::DOUBLE p_vinculo,NULL::DOUBLE p_pureza_cluster,NULL::DOUBLE p_fragmentacao,
          CASE WHEN classe_base='ORIGINAL' THEN 'FORMATO_ORIGINAL_NAO_HOMOLOGADO'
               WHEN classe_base='C' THEN 'ADMIN_EXATO_CQ_PENDENTE'
               WHEN status_modelo='M_EXPERIMENTAL' AND ev.q_dev05 IS NOT NULL THEN 'DEV_ESTRATO_NAO_TRANSPORTADO'
               WHEN status_modelo='M_EXPERIMENTAL' THEN 'SEM_EVIDENCIA_ESTRATO'
               WHEN status_modelo='G_EXPERIMENTAL' THEN 'CLUSTER_PROVISORIO_SEM_PUREZA'
               ELSE 'EPISODIO_OU_ISOLADO_SEM_PROBABILIDADE' END evidencia
          FROM joined j LEFT JOIN evidence ev ON ev.uf=j.uf AND ev.pcdt=j.pcdt AND ev.scenario=j.evidence_scenario AND ev.policy={q(POL[uf][0])}
          LEFT JOIN evidence es ON es.uf=j.uf AND es.pcdt=j.pcdt AND es.scenario=j.evidence_scenario AND es.policy={q(POL[uf][1])}
          LEFT JOIN evidence ep ON ep.uf=j.uf AND ep.pcdt=j.pcdt AND ep.scenario=j.evidence_scenario AND ep.policy={q(POL[uf][2])}""").fetchall()
    n,nd,nb,bad=db.execute("""SELECT count(*),count(DISTINCT row_id),count(pid_sombra),
      count(*) FILTER(WHERE classe_base IN ('ORIGINAL','C') AND pid_sombra IS DISTINCT FROM pid_base) FROM ledger""").fetchone()
    need(n==nd==nb==db.execute('SELECT count(*) FROM base').fetchone()[0] and bad==0,'ledger conservation')
    counts=rows(db,counts_sql('ledger'))
    # Sidecar contains only rows with candidate/provisional additions, not a
    # full duplicate of 184M records. Base + sidecar is the full shadow ledger.
    out=dest/'delta.parquet'
    copy(db,out,"""SELECT row_id,classe_sombra,pid_sombra,status_modelo,pid_m,pid_screen,pid_prata,pid_g,
         score_m,margem_m,score_screen,score_prata,pred_source,scenario,q_vpp_dev05,q_vpp_dev20,q_screen_dev05,q_screen_dev20,q_prata_dev05,q_prata_dev20,
         p_vinculo,p_pureza_cluster,p_fragmentacao,evidencia FROM ledger
         WHERE classe_base IN ('S','U') AND (status_modelo<>'NAO_ELEGIVEL' OR pid_g IS NOT NULL)""")
    density=[];attrs=[]
    if recent:
        # Aggregate only: ties are observable cells of episodes or source IDs,
        # not an information-theoretic proof of unique identity.
        db.execute("""CREATE OR REPLACE TEMP TABLE sig AS SELECT l.pcdt,l.grupo_procedimento,l.classe_base,l.eid,l.pid_base,
          a.* EXCLUDE(source_file,source_row) FROM ledger l JOIN native_attrs a USING(source_file,source_row)""").fetchall()
        expr=[]
        for k in RAW_FIELDS:
            z=col(k);expr+= [f"count(*) FILTER(WHERE {z} IS NOT NULL AND trim({z})<>'' AND NOT regexp_full_match({z},'0+')) n_{k}"]
        attrs=rows(db,'SELECT pcdt,grupo_procedimento,count(*) registros,'+','.join(expr)+' FROM sig GROUP BY ALL')
        for z in attrs:z.update(uf=uf,competencia=comp)
        for kind,cols in [('DEM_TERR','ap_sexo,ap_idade,ap_ceppcn,ap_munpcn'),
                          ('CLINICAL','ap_sexo,ap_idade,ap_ceppcn,ap_munpcn,ap_coduni,ap_cidpri,ap_pripal'),
                          ('RICH','ap_sexo,ap_idade,ap_ceppcn,ap_munpcn,ap_coduni,ap_cidpri,ap_cidsec,ap_pripal,ap_racacor,am_peso,am_altura,ap_qtdapr')]:
            query=f"""WITH c AS (SELECT pcdt,grupo_procedimento,{cols},count(*) n,
                  count(DISTINCT eid) episodes,count(DISTINCT pid_base) FILTER(WHERE classe_base='ORIGINAL') refs
                FROM sig GROUP BY ALL)
                SELECT pcdt,grupo_procedimento,count(*) cells,sum(n)::BIGINT registros,
                  sum(n) FILTER(WHERE episodes>1)::BIGINT records_multiep,
                  sum(n) FILTER(WHERE refs>1)::BIGINT records_multiref,
                  max(episodes) max_episodes,max(refs) max_refs,ln(sum(n)::DOUBLE)-sum(n*ln(n::DOUBLE))/sum(n) entropy_nats FROM c GROUP BY ALL"""
            for z in rows(db,query):
                z.update(uf=uf,competencia=comp,signature=kind)
                z={k:(0 if val is None else val) for k,val in z.items()};density.append(z)
        db.execute('DROP TABLE sig').fetchall();db.execute('DROP TABLE native_attrs').fetchall()
    db.execute('DROP TABLE ledger').fetchall();db.execute('DROP TABLE joined').fetchall()
    check(raw);j=dict(fingerprint=fp,files=[stat(out)],counts=counts,density=density,attrs=attrs,n=n,uf=uf,comp=comp)
    atomic(marker,j);log('AM_DONE',uf,comp,n);return j

def summarize_census(a,records):
    if not records:return
    df=pd.DataFrame([z for r in records for z in r['counts']])
    def add(d):
        d=d.copy();d['pct_admin_candidato']=100*(d.originais+d.recuperados_c)/d.registros
        d['pct_admin_mais_m_dev95_cenario']=100*(d.originais+d.recuperados_c+d.candidatos_q95_dev05)/d.registros
        d['pct_admin_mais_m_dev95_cenario20']=100*(d.originais+d.recuperados_c+d.candidatos_q95_dev20)/d.registros
        d['pct_p95_homologado']=100*d.homologados_p95/d.registros
        d['meta80_admin_potencial']=d.pct_admin_candidato>80
        d['meta80_cenario_dev']=d.pct_admin_mais_m_dev95_cenario>80
        d['meta80_homologado']=d.pct_p95_homologado>80
        return d
    tsv(a.output/'pcdt_mensal.tsv',add(df))
    df['ano']=df.competencia.str[:4]
    ncols=[c for c in df if c not in ('uf','competencia','ano','pcdt','grupo_procedimento')]
    tsv(a.output/'pcdt.tsv',add(df.groupby(['uf','ano','pcdt'],as_index=False)[ncols].sum()))
    tsv(a.output/'pcdt_0604.tsv',add(df[df.grupo_procedimento=='0604'].groupby(['uf','ano','pcdt'],as_index=False)[ncols].sum()))
    tsv(a.output/'uf_ano.tsv',add(df.groupby(['uf','ano'],as_index=False)[ncols].sum()))
    tsv(a.output/'densidade.tsv',[z for r in records for z in r['density']])
    tsv(a.output/'atributos.tsv',[z for r in records for z in r['attrs']])
def cluster_summary(a,db,records):
    out=[]
    for uf in POL:
        pp=[a.output/'private/partitions'/uf/r['comp']/'delta.parquet' for r in records if r['uf']==uf]
        if not pp:continue
        guard(a)
        # Candidate rows only; does not imply the entire R_ history is counted.
        for r in rows(db,f"""WITH g AS (SELECT classe_sombra,pid_sombra,count(*) n
            FROM {pq(pp)} WHERE classe_sombra IN ('M','G') GROUP BY ALL)
            SELECT classe_sombra,count(*) clusters,sum(n)::BIGINT registros,
              sum(n) FILTER(WHERE n>1)::BIGINT registros_em_grupos_multi,
              max(n) max_registros,quantile_cont(n,.5) mediana_registros
            FROM g GROUP BY ALL"""):
            out.append(dict(uf=uf,**r,scope='DELTA_SO_REGISTROS_NOVOS_SEM_PUREZA'))
    tsv(a.output/'trajetorias.tsv',out)

def audit(a):
    s=read(A5/'status.json');need(s['production_assignments']==0 and not s['test_consumed'],'V5A scope')
    cfg=read(ROOT/'med_traj_v2_go_sp_20261213/manifest.json')['config'];root=Path(cfg['root']).resolve()
    need(root.is_dir(),'native root')
    allpaths={uf:sorted((A5/'private/base'/uf).glob('*/rows.parquet'),reverse=True) for uf in POL}
    for uf,ps in allpaths.items():need(len(ps)==s['uf'][uf]['competencias_base']==s['uf'][uf]['competencias_fonte'],'base incomplete')
    # Bind every base/prediction checkpoint, evidence files and source snapshot.
    f=dict(code=sha(__file__),mode=a.mode,v5a=sha(A5/'manifest.json'),v5a_status=sha(A5/'status.json'),
       v5b=sha(B5/'manifest.json') if (B5/'manifest.json').exists() else None,
       base_marks={str(p):sha(p.parent/'done.json') for ps in allpaths.values() for p in ps},
       pred_marks={str(p):sha(p) for r in (A5,B5) for uf in POL for p in sorted((r/'private/inference'/uf/'private/blocks').glob('*/prediction.json'))},
       evidence={uf:sha(A5/f'{uf}_validacao_v4u_pcdt.tsv') for uf in POL},recent_from='202401')
    bind(a.output/'manifest.json',f)
    records=[];inv=[];evidence=[z for uf in POL for z in read_evidence(uf)]
    def competencies():
        pp={(z['uf'],z['comp']) for z in records};avail={(u,p.parent.name) for u,ps in allpaths.items() for p in ps}
        tsv(a.output/'competencias.tsv',[dict(uf=u,competencia=c,status='DONE' if (u,c) in pp else 'PENDING' if (u,c) in avail else 'NO_SOURCE')
           for u in POL for c in (f'{y}{m:02d}' for y in range(2008,2027) for m in range(1,13))])
    competencies()
    tsv(a.output/'evidencia_dev.tsv',evidence)
    prev=Path('/var/tmp/erlen_v5d3_sp_ferre/amostragem.tsv')
    if prev.exists():
        df=pd.read_csv(prev,sep='\t')
        # Available labelled DEV pool before quotas: known + artificially masked
        # were in the frozen reference. NOT the prior among actual missing CNS.
        out=[]
        for role,dd in df.groupby('role'):
            z={str(r.reason):int(r.people) for _,r in dd.iterrows()}
            if {'KNOWN','MASKED','NATURAL'}<=set(z):
                n=sum(z.values());out.append(dict(uf='SP',role=role,available_labelled_dev=n,
                    in_reference=z['KNOWN']+z['MASKED'],proxy_reference_prevalence=(z['KNOWN']+z['MASKED'])/n,
                    scope='DEV_ELIGIBLE_EXCLUDES_EXPOSED_AND_RESERVE_NOT_ACTUAL_CNS_MISSING'))
        tsv(a.output/'prevalencia_proxy.tsv',out)
    db=con(a)
    try:
        db.execute('CREATE TEMP TABLE evidence(uf VARCHAR,scenario VARCHAR,pcdt VARCHAR,policy VARCHAR,q_dev05 DOUBLE,q_dev20 DOUBLE)').fetchall()
        for z in evidence:
            db.execute('INSERT INTO evidence VALUES (?,?,?,?,?,?)',[z[k] for k in ('uf','scenario','pcdt','policy','q_dev05','q_dev20')]).fetchall()
        need(db.execute('SELECT count(*)=count(DISTINCT (uf,scenario,pcdt,policy)) FROM evidence').fetchone()[0],'duplicate evidence')
        planned=sum(map(len,allpaths.values()))
        # Recent first for both UFs, and then historical rows. Use per-UF temp predictions.
        for period in ('recent','historic'):
            for uf in ('GO','SP'):
                guard(a);status(a,'V5E_RUNNING',stage='AM_'+period,uf=uf,completed=len(records),planned=planned)
                if period=='recent':inv.extend(prediction_inventory(a,uf,db));tsv(a.output/'blocos.tsv',inv)
                else:prediction_inventory(a,uf,db)
                for p in allpaths[uf]:
                    if (p.parent.name>='202401')!=(period=='recent'):continue
                    guard(a);records.append(audit_partition(a,db,uf,p,root,evidence))
                    status(a,'V5E_RUNNING',stage='AM_'+period,uf=uf,active=p.parent.name,completed=len(records),planned=planned)
                    if len(records)%8==0:summarize_census(a,records);competencies()
        for uf in POL:need(sum(z['n'] for z in records if z['uf']==uf)==s['uf'][uf]['registros_base'],'UF full conservation')
        summarize_census(a,records)
        cluster_summary(a,db,records)
        status(a,'V5E_RUNNING',stage='PA_APAC_ADMIN')
        pa_audit(a,db,root)
        status(a,'V5E_COMPLETE',stage='COMPLETE',completed=len(records),planned=planned,am_integral=True,
            production_ready=False,warning='Administrative coverage is conditional on CQ; DEV bound is not individual probability or cluster purity.')
    finally:
        summarize_census(a,records);competencies();db.close()

# ----- PA prior to ETL: exact administrative recovery only, no probabilistic PID -----
def native_parts(root):
    inv=defaultdict(list)
    for sub in ('PA','AM','AQ','AR'):
        r=root/sub
        if not r.is_dir():
            r=root/sub.lower()
        if not r.is_dir():continue
        for p in r.rglob('*.parquet'):
            d=dict(x.split('=',1) for x in p.relative_to(root).parts[:-1] if '=' in x)
            u=d.get('uf','').upper();c=d.get('competencia','')
            if u in POL and re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',c) and '202501'<=c<='202612':inv[sub,u,c].append(stat(p.resolve()))
    return inv
def native_admin(db,fs,fields):
    parts=[]
    for f,_,_ in fs:
        av=describe(db,pq([f]));need(set(fields)<=av,'missing required administrative columns')
        parts.append('SELECT '+','.join('trim(CAST('+col(k)+' AS VARCHAR)) '+col(k) for k in fields)+' FROM '+pq([f]))
    return ' UNION ALL '.join(parts)
def auth_valid(k):
    return f"regexp_full_match({k},'[0-9]{{1,15}}') AND regexp_matches({k},'[1-9]')"
def raw_valid(k):
    return f"coalesce(regexp_full_match({k},{q(RAW_PATTERN)}) AND length(replace({k},left({k},1),''))>0 AND left({k},2)<>'99',false)"
def pa_audit(a,db,root):
    inv=native_parts(root);out=[];folder=a.output/'private'/'pa';folder.mkdir(exist_ok=True,mode=0o700)
    for uf in ('GO','SP'):
        for c in sorted({f'{y}{m:02d}' for y in (2025,2026) for m in range(1,13)},reverse=True):
            guard(a);fs={k:sorted(inv.get((k,uf,c),[])) for k in ('PA','AM','AQ','AR')};fp=dict(files=fs,code=sha(__file__))
            p=folder/f'{uf}_{c}.json'
            if p.exists():
                z=read(p);need(z['fingerprint']==fp,'PA checkpoint changed');out+=z['rows'];continue
            rr=[]
            if not fs['PA']:
                rr=[dict(uf=uf,competencia=c,procedimento=g,status='NO_PA_SOURCE',registros=None,admin_potencial=None,conflitos=None,apac_fontes='') for g in ('0604','0304')]
            else:
                check([x for z in fs.values() for x in z])
                try:
                    pa=native_admin(db,fs['PA'],('pa_proc_id','pa_autoriz','pa_cmp','pa_gestao'))
                    db.execute(f"""CREATE OR REPLACE TEMP TABLE pa AS SELECT left({validcode('pa_proc_id')},4) grupo,pa_autoriz auth,pa_cmp cmp,
                     CASE WHEN regexp_full_match(pa_gestao,'[0-9]{{6,7}}') THEN left(pa_gestao,2) END gestor
                     FROM ({pa}) WHERE left({validcode('pa_proc_id')},4) IN ('0604','0304')""").fetchall()
                    subs=('AM','AQ','AR')
                    complete=all(fs[k] for k in subs)
                    if complete:
                        ap=' UNION ALL '.join("SELECT *,"+q(k)+" AS sub FROM ("+native_admin(db,fs[k],('ap_autoriz','ap_cmp','ap_gestao','ap_cnspcn','ap_pripal','ap_sexo'))+")" for k in subs)
                        db.execute(f"""CREATE OR REPLACE TEMP TABLE ap AS SELECT left(ap_gestao,2) gestor,ap_autoriz auth,ap_cmp cmp,
                             count(DISTINCT ap_cnspcn) FILTER(WHERE ap_cnspcn IS NOT NULL AND ap_cnspcn<>'' AND NOT regexp_full_match(ap_cnspcn,'0+')) nraw,
                             count(DISTINCT ap_cnspcn) FILTER(WHERE {raw_valid('ap_cnspcn')}) nvalid,
                             count(DISTINCT ap_sexo) FILTER(WHERE ap_sexo IN ('M','F','1','2')) sexes,
                             count(*) FILTER(WHERE sub='AM' AND left({validcode('ap_pripal')},4)='0604') a0604,
                             count(*) FILTER(WHERE sub IN ('AQ','AR') AND left({validcode('ap_pripal')},4)='0304') a0304
                             FROM ({ap}) WHERE regexp_full_match(ap_gestao,'[0-9]{{6,7}}') AND {auth_valid('ap_autoriz')}
                             AND ap_cmp={q(c)} GROUP BY ALL""").fetchall()
                    for g in ('0604','0304'):
                        if not complete:
                            n=db.execute('SELECT count(*) FROM pa WHERE grupo=?',[g]).fetchone()[0]
                            rr.append(dict(uf=uf,competencia=c,procedimento=g,status='APAC_SOURCE_INCOMPLETE',registros=n,admin_potencial=None,conflitos=None,apac_fontes=','.join(k for k in subs if fs[k])));continue
                        n,m,k=db.execute(f"""SELECT count(*),count(*) FILTER(WHERE a{g}>0 AND nraw=1 AND nvalid=1 AND sexes<=1),
                             count(*) FILTER(WHERE nraw>1 OR sexes>1) FROM pa LEFT JOIN ap USING(gestor,auth,cmp)
                             WHERE grupo={q(g)}""").fetchone()
                        rr.append(dict(uf=uf,competencia=c,procedimento=g,status='ADMIN_POTENTIAL_NOT_ETL',registros=n,admin_potencial=m,conflitos=k,apac_fontes=','.join(subs)))
                except RuntimeError:
                    rr=[dict(uf=uf,competencia=c,procedimento=g,status='SCHEMA_PENDING',registros=None,admin_potencial=None,conflitos=None,apac_fontes='') for g in ('0604','0304')]
                check([x for z in fs.values() for x in z])
            atomic(p,dict(fingerprint=fp,rows=rr));out+=rr;tsv(a.output/'pa_0604_0304.tsv',out)
            log('PA_ADMIN_DONE',uf,c,[z['status'] for z in rr]);status(a,'V5E_RUNNING',stage='PA_APAC_ADMIN',uf=uf,active=c)
    tsv(a.output/'pa_0604_0304.tsv',out)

# ----- existing numeric SP DEV cache on pipeta (no raw identity fields) -----
def get_dev(a,role,bundle,base):
    db=con(a);X=[];Y=[];E=[];T=[];off=0;names=None
    try:
        for key,z in sorted(bundle['blocks'].items()):
            if z['role']!=role:continue
            guard(a);folder=base/key
            ns=[k for k in FIELDS if k in z['names']];need(len(ns)>=6,'FS comparison fields')
            need(names is None or names==ns,'pair schema');names=ns
            t=db.execute(f'SELECT gid,known,unknown_reason,ncand,cep_n,union_n,cep_target_n,pcdts FROM {pq([folder/"targets.parquet"])} ORDER BY gid').fetchdf()
            p=db.execute(f'SELECT gid,ord,y,'+','.join(col(k) for k in ns)+f' FROM {pq([folder/"pairs.parquet"])} ORDER BY gid,ord').fetchdf()
            ep=pd.Index(t.gid).get_indexer(p.gid);y=p.y.to_numpy(bool)
            need(len(t)==z['people'] and len(p)==z['pairs'] and t.gid.is_unique and not p.duplicated(['gid','ord']).any() and (ep>=0).all(),'DEV grain')
            need(not np.any(y&~t.known.to_numpy(bool)[ep]) and np.bincount(ep,weights=y,minlength=len(t)).max(initial=0)<=1,'DEV pair label')
            t['group']=key+':'+t.gid.astype(str);t['pcdts']=t.pcdts.map(lambda x:tuple(str(v) for v in x) if x is not None else ())
            arr=p[ns].to_numpy(np.float32);arr[~np.isfinite(arr)]=-1.
            X.append(arr);Y.append(y);E.append((ep+off).astype(np.int32));T.append(t);off+=len(t)
            log('DEV_CACHE',role,key,len(t),len(p))
    finally:db.close()
    t=pd.concat(T,ignore_index=True);need(t.group.is_unique,'DEV group uniqueness')
    return dict(T=t,X=np.concatenate(X),y=np.concatenate(Y),ep=np.concatenate(E),names=names)
def fs_fit(D,ids):
    ep=D['ep'];y=D['y'];inside=np.isin(ep,ids);n=len(D['T'])
    ix=np.flatnonzero(inside);x=D['X'][ix];Y=y[ix];e=ep[ix]
    need(Y.sum()>=100 and (~Y).sum()>=100,'FS support')
    # Equal group weight for nonmatches; field distributions smoothed on
    # GATE training only. No literal field values or term frequencies exported.
    neg=np.bincount(e[~Y],minlength=n);w=1/np.maximum(1,neg[e])
    model=[]
    for j,k in enumerate(D['names']):
        v=x[:,j];v0=v[v>=0];bp=np.unique(np.quantile(v0,[.05,.25,.5,.75,.9,.97])) if len(v0) else np.array([])
        # Separate missing category; retain repeated exact matches via <= boundaries.
        bins=np.where(v<0,0,1+np.searchsorted(bp,v,side='right'))
        m=np.bincount(bins[Y],minlength=len(bp)+2)+.5;u=np.bincount(bins[~Y],weights=w[~Y],minlength=len(bp)+2)+.5
        model.append((bp,np.log((m/m.sum())/(u/u.sum()))))
    return model
def fs_scores(D,model):
    z=np.zeros(len(D['y']),float)
    for j,(bp,w) in enumerate(model):
        v=D['X'][:,j];bi=np.where(v<0,0,1+np.searchsorted(bp,v,side='right'));z+=w[bi]
    return z
def top(D,z):
    ep=D['ep'];T=D['T'];n=len(T)
    order=np.lexsort((np.arange(len(z)),-z,ep));e=ep[order]
    first=np.r_[True,e[1:]!=e[:-1]] if len(e) else np.empty(0,bool);lead=order[first];ix=ep[lead]
    has=np.zeros(n,bool);has[ix]=True
    best=np.full(n,-50.);best[ix]=z[lead]
    sec=np.full(n,-50.);runner=np.flatnonzero(first)+1;runner=runner[runner<len(e)];runner=runner[e[runner]==e[runner-1]]
    sec[e[runner]]=z[order[runner]]
    nn=np.bincount(ep,minlength=n);good=np.zeros(n,bool);good[ix]=D['y'][lead]
    gap=np.full(n,-1.);sex=np.zeros(n)
    gap[ix]=D['X'][lead,D['names'].index('gap_months')];sex[ix]=D['X'][lead,D['names'].index('sex_match')]
    hard=has&(sex==1)&(gap>=0)&(gap<=36)&(T.union_n.to_numpy()<=64)&(T.ncand.to_numpy()<=64)&(T.cep_n.to_numpy()<=64)&(best-sec>1e-9)
    # Normalize over candidate set plus null state learned downstream.
    lse=np.zeros(n);np.add.at(lse,ep,np.exp(np.clip(z-best[ep],-80,0)));share=1/np.maximum(1,lse)
    X=np.column_stack([best,np.clip(best-sec,0,60),np.log1p(nn),np.log1p(np.maximum(0,T.cep_target_n)),
        np.log1p(np.maximum(0,T.union_n)),share,gap,sex])
    return dict(good=good,hard=hard,has=has,X=X,raw=best,share=share,nn=nn)
def train_split(D,ids,seed):
    rng=np.random.default_rng(seed);ids=rng.permutation(ids);cut=int(.65*len(ids))
    fit,gate=ids[:cut],ids[cut:];need(not np.intersect1d(fit,gate).size,'internal split')
    mod=fs_fit(D,fit);tp=top(D,fs_scores(D,mod))
    g=gate[tp['hard'][gate]];need(len(g)>200 and np.unique(tp['good'][g]).size==2,'null fit support')
    # Predict the probability of the TOP candidate being valid vs NULL decision
    # (includes present-but-misranked). Logistic score is DEV-prior dependent.
    gate_mod=LogisticRegression(C=.3,max_iter=160,random_state=seed).fit(tp['X'][g],tp['good'][g])
    return mod,gate_mod
def scores(D,model):
    mod,gate=model;tp=top(D,fs_scores(D,mod))
    # Further compare frequency-aware density penalty and two-stage null.
    p0=tp['raw'];p1=p0-np.log1p(np.maximum(0,D['T'].cep_target_n.to_numpy()))-.5*np.log1p(tp['nn'])
    p2=gate.predict_proba(tp['X'])[:,1]
    # Explicit mass for null vs all non-null; remaining candidate mass
    # is uncalibrated, so report only rejection rank, not literal posterior.
    return tp,{'FS_SUPERVISED':p0,'FS_DENSITY':p1,'FS_NULL_GATE':p2}
def thresholds(T,good,hard,score):
    candidates=np.unique(np.quantile(score[hard],np.linspace(0,1,201))) if hard.any() else np.array([])
    kn=T.known.to_numpy(bool);reason=T.unknown_reason.to_numpy()
    best={};keys={}
    for v in candidates:
        r=metric(kn,reason,good,hard&(score>=v))
        if r['accepted']<MIN:continue
        tests={'GOLD':r['gold_math'],'P95_DEV':r['ppv_l95_05']>=.95 and r['precision']>=.95,
               'BEST_BOUND':True,'SCREEN':r['precision']>=.995 and r['ci95_lower']>=.99 and r['wrong_natural']==r['wrong_masked']==0}
        for k,ok in tests.items():
            order=(r['ppv_l95_05'],r['correct']) if k=='BEST_BOUND' else (r['correct'],r['ppv_l95_05'])
            if ok and order>keys.get(k,(-1,-1)):keys[k]=order;best[k]=float(v)
    return best
def dev_eval(T,good,hard,score,pol,phase,cfg):
    rr=[];pc=[]
    kn=T.known.to_numpy(bool);reason=T.unknown_reason.to_numpy();catalog=sorted({p for qs in T.pcdts for p in qs})
    for tier,th in pol.items():
        accept=hard&(score>=th)
        rr.append(dict(phase=phase,variant=cfg,tier=tier,threshold=th,**metric(kn,reason,good,accept)))
        for code in catalog:
            ix=np.array([code in z for z in T.pcdts],bool)
            pc.append(dict(phase=phase,variant=cfg,tier=tier,pcdt=code,**metric(kn[ix],reason[ix],good[ix],accept[ix])))
    return rr,pc
def dev(a):
    import suslabx_pid_v5d5_ampliado as m
    need(sha(m.__file__)=='e97c7a1d6521f5c49ca7892f7528b9863cc26c808ee2e56e41413ad4618eb884','D5 code mismatch')
    bundle=m.verify_export();base=m.EXPORT
    f=dict(code=sha(__file__),mode=a.mode,bundle=sha(base/'bundle.json'),prior_grid=list(PRIORS),fields=list(FIELDS))
    bind(a.output/'manifest.json',f)
    import joblib
    G=get_dev(a,'GATE',bundle,base);T=G['T'];n=len(T);gateids=set(T.group)
    configs=('FS_SUPERVISED','FS_DENSITY','FS_NULL_GATE')
    oof={k:np.full(n,np.nan) for k in configs};good=np.zeros(n,bool);hard=np.zeros(n,bool);seen=np.zeros(n,int)
    for fold,(tr,va) in enumerate(GroupKFold(5).split(T,groups=T.group)):
        guard(a);status(a,'V5E_RUNNING',stage='FS_GATED_OOF',fold=fold)
        p=a.output/'private'/f'fold{fold}.joblib';mark=p.with_suffix('.json')
        if mark.exists():
            z=read(mark);need(z['manifest']==sha(a.output/'manifest.json') and z['sha']==sha(p),'fold integrity');ob=joblib.load(p)
        else:
            with threadpool_limits(limits=a.ml_threads):
                model=train_split(G,tr,501+fold);tp,pp=scores(G,model)
            ob=dict(va=va,good=tp['good'][va],hard=tp['hard'][va],scores={k:pp[k][va] for k in configs})
            tmp=p.with_suffix('.tmp');joblib.dump(ob,tmp,compress=1);os.replace(tmp,p);atomic(mark,dict(manifest=sha(a.output/'manifest.json'),sha=sha(p)))
        need(np.array_equal(va,ob['va']),'fold order');good[va]=ob['good'];hard[va]=ob['hard'];seen[va]+=1
        for k in configs:oof[k][va]=ob['scores'][k]
        log('FS_FOLD_DONE',fold,len(va));del ob;gc.collect()
    need((seen==1).all() and all(np.isfinite(z).all() for z in oof.values()),'OOF completeness')
    policies={};rr=[];pcs=[]
    for k in configs:
        policies[k]=thresholds(T,good,hard,oof[k]);r,p=dev_eval(T,good,hard,oof[k],policies[k],'GATE',k);rr+=r;pcs+=p
    tsv(a.output/'metricas_gate.tsv',rr);tsv(a.output/'pcdt_gate.tsv',pcs);bind(a.output/'freeze_dev.json',policies)
    p=a.output/'private'/'fs_model.joblib';mark=p.with_suffix('.json')
    if mark.exists():
        z=read(mark);need(z['manifest']==sha(a.output/'manifest.json') and z['sha']==sha(p),'model integrity');model=joblib.load(p)
    else:
        with threadpool_limits(limits=a.ml_threads):model=train_split(G,np.arange(n),501)
        tmp=p.with_suffix('.tmp');joblib.dump(model,tmp,compress=1);os.replace(tmp,p);atomic(mark,dict(manifest=sha(a.output/'manifest.json'),sha=sha(p)))
    del G,T,oof;gc.collect();guard(a);status(a,'V5E_RUNNING',stage='FS_CAL')
    H=get_dev(a,'CAL',bundle,base);T=H['T'];need(set(T.group).isdisjoint(gateids),'GATE/CAL overlap')
    with threadpool_limits(limits=a.ml_threads):tp,pp=scores(H,model)
    rr=[];pcs=[]
    for k in configs:
        r,p=dev_eval(T,tp['good'],tp['hard'],pp[k],policies[k],'CAL',k);rr+=r;pcs+=p
    tsv(a.output/'metricas.tsv',rr);tsv(a.output/'pcdt.tsv',pcs)
    calibration=[]
    v=pp['FS_NULL_GATE']
    for lo,hi in zip([0.,.1,.25,.5,.75,.9,.95,.99],[.1,.25,.5,.75,.9,.95,.99,1.000001]):
        ix=tp['hard']&(v>=lo)&(v<hi)
        if ix.any():
            calibration.append(dict(phase='CAL',score_lo=lo,score_hi=min(hi,1.),score_mean=float(v[ix].mean()),
                brier_dev=float(np.mean((v[ix]-tp['good'][ix])**2)),
                **metric(T.known.to_numpy(bool),T.unknown_reason.to_numpy(),tp['good'],ix)))
    tsv(a.output/'calibracao.tsv',calibration)
    # Group-level risk and abstention: no individual posterior exported.
    tsv(a.output/'candidatos.tsv',[dict(phase='CAL',groups=len(T),known=int(T.known.sum()),top_correct=int(tp['good'].sum()),top_hard_correct=int((tp['good']&tp['hard']).sum()),
         with_candidate=int(tp['has'].sum()),prevalence_designed=float(T.known.mean()))])
    # D5/6/7/8 outputs already aggregated, no new TEST or raw labels.
    baseline=[]
    for k in (5,6,7,8):
        pp0=Path(f'/var/tmp/erlen_v5d{k}_pipeta_ferre/metricas.tsv')
        if pp0.exists():
            dd=pd.read_csv(pp0,sep='\t');dd=dd[(dd.phase=='CAL')&(dd.accepted>0)]
            if len(dd):
                r=dd.loc[dd.projected_ppv_l95_05.idxmax()]
                baseline.append(dict(version=f'V5D{k}',variant=r.variant,track=r.track,tier=r.tier,precision=r.precision,recall=r.recall,ppv_l95_05=r.projected_ppv_l95_05))
    baseline+= [dict(version='V5E',variant=r['variant'],track='FS',tier=r['tier'],precision=r['precision'],recall=r['recall'],ppv_l95_05=r['ppv_l95_05']) for r in rr]
    tsv(a.output/'comparacao.tsv',baseline)
    best=max(rr,key=lambda r:r['ppv_l95_05'],default=None)
    status(a,'V5E_COMPLETE',stage='COMPLETE',best=best,qualified_dev=sum(r['gold_math'] for r in rr),production_ready=False,
           warning='SP exposed development only; numerical pair density is not exact raw-field frequency; NULL gate is not a transported individual probability.')
def contract(a):
    atomic(a.output/'contrato_pid.json',dict(version='V5E',scope='SHADOW_ONLY',join=['uf','competencia','row_id'],
       base='V5A private/base/UF/competencia/rows.parquet; one row per source physical row',
       delta='V5E private/partitions/UF/competencia/delta.parquet; LEFT JOIN row_id within partition',
       pid_base='immutable reference, C, episode or singleton',pid_sombra='experimental; fall back pid_base when no delta',
       candidates=['pid_m','pid_screen','pid_prata','pid_g'],scores='uncalibrated; no identity probability',
       q_vpp_dev05='lower bound for exact UF/PCDT/policy and exposed CAL/LATE_CAL scenario, prior .05; not individual or cluster confidence',
       q_vpp_dev20='sensitivity only, assumed prior .20',p_vinculo=None,p_pureza_cluster=None,p_fragmentacao=None,
       semantics='Null means not estimated. Never coerce to 0 or 1. P95 coverage requires calibrated linkage AND cluster risk.',
       source_admin='Original/C volumes are structural potential, not validated P95; no automatic production writes',
       production_gate=['snapshot/source key reconciliation with SABEIS','administrative CQ','independent validation of model and cluster','explicit user approval','versioned staging and rollback'],
       coverage='all observed source records in denominator; missing competencies and pending scored parts explicit'))
def sample_plan(a):
    r=[]
    for pi in PRIORS:
        for rec in (.03,.05,.1,.2,.3,.5):
            k=20000;rl=cp(round(k*rec),k,True);wh=cp(0,k,False);f=(rl/99-wh)*pi/(1-pi)
            r.append(dict(prior=pi,recall=rec,known=k,optimistic_zero_errors_each_unknown=math.ceil(math.log(.0125)/math.log1p(-rec/99*pi/(1-pi))),
                simultaneous_zero_errors_each_unknown=math.ceil(math.log(.0125)/math.log1p(-f)) if f>0 else None))
    tsv(a.output/'amostra_necessaria.tsv',r)
def pack(a):
    allowed=('contrato_pid.json','status.json','manifest.json','competencias.tsv','pcdt_mensal.tsv','pcdt.tsv','pcdt_0604.tsv','uf_ano.tsv','densidade.tsv','atributos.tsv','blocos.tsv','evidencia_dev.tsv','pa_0604_0304.tsv','amostra_necessaria.tsv','prevalencia_proxy.tsv','trajetorias.tsv',
      'metricas_gate.tsv','pcdt_gate.tsv','calibracao.tsv','freeze_dev.json','metricas.tsv','candidatos.tsv','comparacao.tsv')
    tmp=a.archive.with_suffix('.tmp');files=[a.output/k for k in allowed if (a.output/k).is_file()]
    need(files,'no aggregate files')
    with tarfile.open(tmp,'w:gz') as t:
        for p in files:
            need(not p.is_symlink(),'report symlink');t.add(p,arcname=p.name,recursive=False)
    os.replace(tmp,a.archive);log('PACK',a.archive,a.archive.stat().st_size)
def selftest(a):
    rng=np.random.default_rng(123);n=1800;ep=np.repeat(np.arange(n),3);kn=np.arange(n)<600;reason=np.where(kn,'KNOWN',np.where(np.arange(n)<1200,'NATURAL','MASKED'))
    y=kn[ep]&(np.tile(np.arange(3),n)==0)
    T=pd.DataFrame(dict(group=np.arange(n).astype(str),known=kn,unknown_reason=reason,ncand=3,cep_n=3,union_n=3,cep_target_n=2,pcdts=[('012_ARU',)]*n))
    names=list(FIELDS[:8]);X=rng.random((len(y),len(names))).astype(np.float32)
    for j,k in enumerate(names):
        if k=='sex_match':X[:,j]=1
        elif k=='gap_months':X[:,j]=18
        else:X[:,j]+=y*2
    D=dict(T=T,X=X,y=y,ep=ep,names=names)
    with threadpool_limits(limits=2):
        model=train_split(D,np.arange(n),13);tp,pp=scores(D,model)
    need(np.isfinite(pp['FS_NULL_GATE']).all() and tp['good'].sum()>400,'FS/null synthetic')
    r=metric(kn,reason,kn,kn);need(r['precision']==1 and r['recall']==1 and not r['gold_math'],'small sample not homologated')
    sample_plan(a);log('SELFTEST_OK V5E')
def main():
    os.umask(0o077);p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('audit','dev','pack','self-test'));p.add_argument('--output',type=Path,required=True)
    p.add_argument('--archive',type=Path);p.add_argument('--budget-min',type=int,default=345);p.add_argument('--memory',default='10GB')
    p.add_argument('--sql-threads',type=int,default=2);p.add_argument('--ml-threads',type=int,default=2);p.add_argument('--max-rss-gib',type=int,default=22)
    a=p.parse_args();a.start=time.monotonic();a.progress={};a.output=safe_dir(a.output);safe_dir(a.output/'private')
    if a.mode=='pack':need(a.archive is not None,'archive required');pack(a);return
    if a.mode=='self-test':selftest(a);return
    host=os.uname().nodename.split('.')[0];need((host,a.mode) in (('bureta','audit'),('pipeta','dev')),'host assignment')
    need(a.sql_threads<= (4 if a.mode=='audit' else 2) and a.ml_threads<= (6 if a.mode=='audit' else 2),'thread cap')
    status(a,'V5E_RUNNING',stage='PREFLIGHT');sample_plan(a);contract(a)
    try:
        with contextlib.ExitStack() as st:
            roots=(A5,B5) if a.mode=='audit' else (Path('/var/tmp/erlen_v5d5_sp_export_ferre'),)
            for p in roots:
                if (p/'.lock').exists():
                    fd=st.enter_context((p/'.lock').open('rb'));fcntl.flock(fd,fcntl.LOCK_SH|fcntl.LOCK_NB)
            if a.mode=='audit':audit(a)
            else:dev(a)
    except (Stop,KeyboardInterrupt) as ex:
        status(a,'V5E_BUDGET_STOP',reason=str(ex));raise SystemExit(75)
    except Exception as ex:
        status(a,'V5E_FAILED',error_type=type(ex).__name__);raise
if __name__=='__main__':main()
