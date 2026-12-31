#!/usr/bin/env python3
"""V5I: aggregate longitudinal census, administrative-reference QC, temporal
authorization audit, and frozen DEV route ablation. No production writes.
All row-level sidecars remain private on the authorized hosts."""
import argparse, csv, hashlib, itertools, json, math, os, re, shutil, socket, subprocess, tarfile, time
from pathlib import Path
from collections import defaultdict
from types import SimpleNamespace
import suslabx_pid_v5f_nacional as f
import suslabx_pid_v5g_persistencia as g
from suslabx_pid_v5f_nacional import need, log, q, pq, h, st, verify, rd, atomic, bind, tsv, query, run, copy, private, status, guard, con, UF, MONTHS, SUBS, SSH, SCP
os.umask(0o077)
G=Path('/var/tmp/erlen_v5g_bureta_ferre')
H=Path('/var/tmp/erlen_v5h_bureta_ferre')
G_PIN='ebd777f35ce113cc277cf1dfa62861313ce4023ad659e9b0165845fc59a099c7'
H_PIN='d240d5331114a5afa954d7d2d484c00ea146a4ecd209f54bee959901a8d0265f'
V2=f.ROOT/'med_traj_v2_go_sp_20261213'
V3=f.ROOT/'med_traj_v3_go_sp_20261215'
REMOTE='/var/tmp/erlen_v5i1_bureta_ferre'
CLASSES=('ORIGINAL','C','M','G','S','U')
ROUTES=('MC','MD','CD','CM','FR','MRG','CRG','MDO','CDO','MMC','CMC','FCD','RGD')
BUCKETS=64
LISTS=('auths','procs','cids','resid','attend','cnes','resmonth','month_list')
SUMS=('n','sex_m','sex_f','n_age','n_time_mismatch','n_original','n_c','n_m','n_g','n_s','n_u')
QC_MIN_MONTHS=2
AP_FIELDS=('ap_autoriz','ap_cmp','ap_mvm','ap_gestao','ap_pripal','ap_cidpri','ap_cidsec','ap_sexo','ap_coidade','ap_idade','ap_munpcn','ap_ufmun','ap_coduni','ap_dtinic','ap_dtfim')
PA_FIELDS=('pa_autoriz','pa_cmp','pa_mvm','pa_gestao','pa_proc_id','pa_cidpri','pa_cidsec','pa_sexo','pa_idade','pa_munpcn','pa_ufmun','pa_coduni','pa_docorig')
def guard(a):
    mode=a.mode
    try:
        if getattr(a,'fixture',False):a.mode='self-test'
        elif mode in ('iq-recent','routes'):a.mode='iq'
        f.guard(a)
    finally:a.mode=mode
    if a.mode!='self-test' and not getattr(a,'fixture',False) and shutil.disk_usage(a.output).free<180*10**9:
        raise f.Stop('NVMe: 120GB reserve + 60GB spill')
def con(a):
    db=f.con(a);run(db,"SET max_temp_directory_size='60GB'");return db
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True).encode()).hexdigest()
def mstr(i):return f'{i//12:04d}{i%12+1:02d}'
def complete(a,stage,**kw):status(a,'V5I_RUNNING',stage=stage,**kw)
def checked_marker(p,pin):
    z=rd(p);need(z['fp']['code']==pin,'ledger version changed: '+str(p));verify(z['files']);return z
def finish_mark(p,fp,files,**kw):atomic(p,dict(fp=fp,files=[st(x) for x in files],**kw))
def reuse(p,fp):
    if not p.exists():return None
    z=rd(p);need(z['fp']==fp,'checkpoint provenance changed: '+str(p));verify(z['files']);return z
def start_state(a):
    gs=rd(G/'status.json');hs=rd(H/'status.json');ha=rd(H/'audit_status.json')
    need(gs['status']=='V5G_COMPLETE' and hs['status']=='V5H_COMPLETE' and ha['status']=='AUDIT_COMPLETE','V5H source/audit incomplete')
    need(hs['run_id']==a.parent_run,'wrong parent run')
    gm=rd(G/'manifest.json');hm=rd(H/'manifest.json')
    need(gm['code']==G_PIN and hm['code']==H_PIN and hm['v5g']==h(G/'manifest.json'),'G/H lineage')
    return Path(gm['source']).resolve()
def inputs(a):
    root=start_state(a);months=defaultdict(dict);inv={}
    for base,pin in ((G,G_PIN),(H,H_PIN)):
        for p in sorted((base/'private/month').glob('*/*/done.json')):
            z=checked_marker(p,pin);u,c=z['fp']['uf'],z['fp']['comp']
            need(p.parent.parent.name==u and p.parent.name==c and u in UF and c in MONTHS,'marker grain')
            k=(u,c);fs=z['fp']['sources'];inv.setdefault(k,{s:[] for s in (*SUBS,'PA')})
            for sub,files in fs.items():
                if files:
                    need(not inv[k][sub] or inv[k][sub]==files,'source disagreement')
                    inv[k][sub]=files
            names=('AM','PA0604') if base==G else ('AQ','AR','PA0304','PA0604')
            for name in names:
                lp=p.parent/(name+'.parquet')
                if not lp.is_file():continue
                need(st(lp) in z['files'],'untracked ledger')
                need(name not in months[k],'overlapping G/H scope')
                sub='PA' if name.startswith('PA') else name
                need(inv[k][sub],'missing physical source')
                months[k][name]=dict(path=str(lp),marker=str(p),marker_sha=h(p),files=inv[k][sub])
    need(len(months)>0,'no ledger units')
    # Parent manifest fixes the full inventory; source availability is explicit.
    return root,months,inv
def raw_sql(db,sub,files,root,scope):
    fields=AP_FIELDS if sub in SUBS else PA_FIELDS
    p='ap' if sub in SUBS else 'pa'
    age=g.ap_age() if sub in SUBS else f.age('pa_idade')
    proc='ap_pripal' if sub in SUBS else 'pa_proc_id'
    date0="cast(try_strptime(ap_dtinic,'%Y%m%d') AS DATE)" if sub in SUBS else 'NULL::DATE'
    date1="cast(try_strptime(ap_dtfim,'%Y%m%d') AS DATE)" if sub in SUBS else 'NULL::DATE'
    doc="'P'" if sub in SUBS else 'pa_docorig'
    z=g.project(db,files,fields,(),root)
    where='' if sub in SUBS else f" WHERE {f.pcode(proc)}={q(scope)}"
    def mun(x):return f"CASE WHEN regexp_full_match({x},'[0-9]{{6,7}}') AND regexp_matches({x},'[1-9]') THEN left({x},6) END"
    return f"""SELECT source_file,source_row,{p}_cmp cmp,{p}_mvm mvm,
      CASE WHEN regexp_full_match({p}_gestao,'[0-9]{{6,7}}') THEN left({p}_gestao,2) END gestor,
      {p}_autoriz auth,{doc} doc,{f.sx(p+'_sexo')} sx,{age} age,
      CASE WHEN regexp_full_match({proc},'[0-9]{{1,10}}') AND regexp_matches({proc},'[1-9]') THEN lpad({proc},10,'0') END proc,
      CASE WHEN regexp_full_match({f.cid(p+'_cidpri')},'[A-Z][0-9]{{2}}[0-9A-Z]?') THEN {f.cid(p+'_cidpri')} END cid1,
      CASE WHEN regexp_full_match({f.cid(p+'_cidsec')},'[A-Z][0-9]{{2}}[0-9A-Z]?') THEN {f.cid(p+'_cidsec')} END cid2,
      {mun(p+'_munpcn')} resid,{mun(p+'_ufmun')} attend,
      CASE WHEN regexp_full_match({p}_coduni,'[0-9]{{1,7}}') AND regexp_matches({p}_coduni,'[1-9]') THEN lpad({p}_coduni,7,'0') END cnes,
      {date0} dt0,{date1} dt1 FROM ({z}) {where}"""
def obs_table(db,root,u,c,name,d):
    sub='PA' if name.startswith('PA') else name
    src=raw_sql(db,sub,d['files'],root,name[2:] if sub=='PA' else '')
    l=pq([d['path']]);month=f.mi(c)
    run(db,f"""CREATE OR REPLACE TEMP TABLE obs AS SELECT l.*,r.* EXCLUDE(source_file,source_row),
       r.source_row IS NOT NULL matched,
       coalesce(r.gestor={q(UF[u])} AND {f.auth_ok()} AND r.cmp={q(c)} AND r.doc IN ('P','S'),false) key_ok,
       CASE WHEN regexp_full_match(r.auth,'[0-9]{{1,15}}') AND regexp_matches(r.auth,'[1-9]') AND r.gestor IS NOT NULL THEN sha256(r.gestor||':'||r.auth) END authid,
       CASE WHEN age IS NOT NULL AND cmp={q(c)} THEN {month}-12*age-12 END blo,
       CASE WHEN age IS NOT NULL AND cmp={q(c)} THEN {month}-12*age END bhi
       FROM {l} l LEFT JOIN ({src}) r ON l.source_file=r.source_file AND l.source_row=r.source_row""")
    n,nm,nr=db.execute('SELECT count(*),count(*) FILTER(WHERE matched),count(DISTINCT row_id) FROM obs').fetchone()
    exp=db.execute(f'SELECT count(*) FROM {l}').fetchone()[0]
    need(n==nm==nr==exp,'native/ledger grain mismatch '+u+'/'+c+'/'+name)
    return n
def aggregate_select():
    return """count(*)::BIGINT n,count(*) FILTER(WHERE sx=1)::BIGINT sex_m,count(*) FILTER(WHERE sx=2)::BIGINT sex_f,
       count(blo)::BIGINT n_age,count(*) FILTER(WHERE cmp IS DISTINCT FROM competencia)::BIGINT n_time_mismatch,
       max(blo)::INTEGER blo,min(bhi)::INTEGER bhi,
       count(*) FILTER(WHERE cls='ORIGINAL')::BIGINT n_original,count(*) FILTER(WHERE cls='C')::BIGINT n_c,
       count(*) FILTER(WHERE cls='M')::BIGINT n_m,count(*) FILTER(WHERE cls='G')::BIGINT n_g,
       count(*) FILTER(WHERE cls='S')::BIGINT n_s,count(*) FILTER(WHERE cls='U')::BIGINT n_u,
       coalesce(list(DISTINCT authid) FILTER(WHERE authid IS NOT NULL),[]::VARCHAR[]) auths,
       coalesce(list(DISTINCT proc) FILTER(WHERE proc IS NOT NULL),[]::VARCHAR[]) procs,
       list_distinct(list_concat(coalesce(list(DISTINCT cid1) FILTER(WHERE cid1 IS NOT NULL),[]::VARCHAR[]),coalesce(list(DISTINCT cid2) FILTER(WHERE cid2 IS NOT NULL),[]::VARCHAR[]))) cids,
       coalesce(list(DISTINCT resid) FILTER(WHERE resid IS NOT NULL),[]::VARCHAR[]) resid,
       coalesce(list(DISTINCT attend) FILTER(WHERE attend IS NOT NULL),[]::VARCHAR[]) attend,
       coalesce(list(DISTINCT cnes) FILTER(WHERE cnes IS NOT NULL),[]::VARCHAR[]) cnes,
       coalesce(list(DISTINCT competencia||':'||resid) FILTER(WHERE resid IS NOT NULL),[]::VARCHAR[]) resmonth,
       list(DISTINCT competencia) month_list"""
def summed():
    return ','.join([f'sum({x})::BIGINT {x}' for x in SUMS]+['max(blo)::INTEGER blo','min(bhi)::INTEGER bhi']+[f'list_distinct(flatten(list({x}))) {x}' for x in LISTS])
def class_expr():
    return """CASE WHEN n_original+n_c=n THEN 'ADMIN' WHEN n_original+n_c>0 AND n_m>0 AND n_original+n_c+n_m=n THEN 'ADMIN_M'
      WHEN n_m=n THEN 'M' WHEN n_g=n THEN 'G' WHEN n_s=n THEN 'S' WHEN n_u=n THEN 'U' ELSE 'MIXED_OTHER' END"""
def profile(db,dest):
    # EXP grouping counts a PID once in each cohort. BASE monthly class census
    # is separately exact; aggregate distributions use EXP and original-only.
    copy(db,dest,f"""SELECT *,hash(pid)%{BUCKETS} bucket FROM (
       SELECT 'EXP' lane,uf,sub,pcdt,procgrp,pid,{aggregate_select()} FROM
       (SELECT *,pid_experimental pid,classe_experimental cls FROM obs) GROUP BY ALL
       UNION ALL SELECT 'REF_ORIGINAL' lane,uf,sub,pcdt,procgrp,pid,{aggregate_select()} FROM
       (SELECT *,pid_base pid,classe_base cls FROM obs WHERE classe_base='ORIGINAL' AND sub IN ('AM','AQ','AR')) GROUP BY ALL)
       ORDER BY bucket""")

def dist_sql(rel,extra=""):
    fields=('n','n_month','span_month','n_auth','n_proc','n_cid','n_res','n_att','n_cnes')
    vals=[]
    for x in fields:
        vals.extend([f'avg({x}) {x}_mean',f'stddev_samp({x}) {x}_sd',f'min({x}) {x}_min',f'quantile_cont({x},0.25) {x}_q1',f'median({x}) {x}_median',f'quantile_cont({x},0.75) {x}_q3',f'max({x}) {x}_max'])
    return f"""SELECT uf,sub,pcdt,procgrp,lane,classe,count(*)::BIGINT pids,sum(n)::BIGINT registros,
      count(*) FILTER(WHERE n=1)::BIGINT pids_um_reg,
      count(*) FILTER(WHERE n_month=1)::BIGINT pids_uma_comp,
      count(*) FILTER(WHERE n_month<3)::BIGINT pids_menos3_comp,
      count(*) FILTER(WHERE sex_m>0 AND sex_f>0)::BIGINT pids_sexo_misto,
      count(*) FILTER(WHERE blo>bhi+1)::BIGINT pids_idade_incomp,
      count(*) FILTER(WHERE n_res>1)::BIGINT pids_res_mult,
      {','.join(vals)} FROM {rel} GROUP BY ALL"""
def metrics_sql(rel):
    return f"""SELECT *,{class_expr()} classe,list_count(month_list)::INTEGER n_month,
       (cast(substr(list_max(month_list),1,4) AS INTEGER)*12+cast(substr(list_max(month_list),5,2) AS INTEGER)-
        cast(substr(list_min(month_list),1,4) AS INTEGER)*12-cast(substr(list_min(month_list),5,2) AS INTEGER)+1)::INTEGER span_month,
       list_count(auths)::INTEGER n_auth,list_count(procs)::INTEGER n_proc,list_count(cids)::INTEGER n_cid,
       list_count(resid)::INTEGER n_res,list_count(attend)::INTEGER n_att,list_count(cnes)::INTEGER n_cnes FROM {rel}"""
def month_job(a,db,root,u,c,names,folder,devrefs):
    folder=private(folder);mark=folder/'done.json';fp=digest([h(__file__),u,c,names,getattr(a,'devfp',None)])
    z=reuse(mark,fp)
    if z:return z
    paths=[];counts=[];adj=[]
    for name,d in sorted(names.items()):
        guard(a);verify(d['files']);need(h(d['marker'])==d['marker_sha'],'ledger marker changed')
        n=obs_table(db,root,u,c,name,d)
        pr=folder/(name+'.parquet');profile(db,pr);paths.append(pr)
        rs=query(db,"""SELECT uf,competencia comp,sub,pcdt,procgrp,classe_base,classe_experimental,count(*)::BIGINT registros,
              CASE WHEN sub='PA' THEN NULL ELSE count(*) FILTER(WHERE cnspcn_ausente)::BIGINT END cnspcn_ausentes,
              CASE WHEN sub='PA' THEN NULL ELSE count(*) FILTER(WHERE formato_outro)::BIGINT END outros_formatos,
              count(*) FILTER(WHERE chave_avaliada)::BIGINT chaves_avaliadas,
              count(*) FILTER(WHERE chave_avaliada AND conflito_chave)::BIGINT conflitos,
              count(*) FILTER(WHERE cmp IS DISTINCT FROM competencia)::BIGINT divergencia_comp
              FROM obs GROUP BY uf,competencia,sub,pcdt,procgrp,classe_base,classe_experimental""")
        need(sum(x['registros'] for x in rs)==n,'class census conservation');counts.extend(rs)
        if c>='202311':
            ad=private(a.output/'private/adj'/u/c)
            if name in SUBS:
                ep=ad/(name+'_e.parquet')
                # Original raw token only. Invalid raw formats are explicit vetoes.
                copy(db,ep,"""SELECT authid,competencia comp,sub,procgrp,
                  CASE WHEN classe_base='ORIGINAL' THEN pid_base END ref,
                  formato_outro invalid,sx,blo,bhi,dt0,dt1,mvm,count(*)::BIGINT n
                  FROM obs WHERE key_ok GROUP BY ALL""");adj.append(ep)
            tp=ad/(name+'_t.parquet')
            sel=f" OR (sub<>'PA' AND classe_base='ORIGINAL' AND substr(pid_base,3) IN (SELECT ref FROM {devrefs}))" if u in ('GO','SP') else ''
            copy(db,tp,f"""SELECT authid,competencia comp,sub,pcdt,procgrp,sx,blo,bhi,
               CASE WHEN classe_base='ORIGINAL' THEN pid_base END truth,
               CASE WHEN classe_base='ORIGINAL' THEN 'MASKED_DEV_KEY_MONTH' ELSE 'UNRESOLVED' END regime,
               count(*)::BIGINT n FROM obs WHERE key_ok AND ((classe_base IN ('S','U') AND (sub='PA' OR cnspcn_ausente)){sel}) GROUP BY ALL""");adj.append(tp)
        verify(d['files'])
    atomic(folder/'counts.json',counts);paths.append(folder/'counts.json')
    finish_mark(mark,fp,paths+adj,profiles=[str(p) for p in paths if p.suffix=='.parquet'],adj=[str(p) for p in adj],counts=counts)
    return rd(mark)
def digest_info(paths):return {p.name:dict(size=p.stat().st_size,sha256=h(p)) for p in paths}
def dev_selection(a,db):
    # Only public previous DEV samples, no sealed TEST labels.
    samples=[V3/'private'/f'sample_{z}_{u}'/'targets.parquet' for z in ('GATE','CAL') for u in ('GO','SP')]
    need(all(p.is_file() for p in samples),'DEV samples missing')
    # V4G reserve additionally excluded; V3 exact heldout used as ID-only veto.
    held=V3/'private/reserve/heldout.parquet'
    a.devfp=digest([st(p) for p in samples+[held]])
    run(db,f"""CREATE TEMP TABLE devrefs AS SELECT DISTINCT s.ref FROM {pq(samples)} s
       WHERE hash('v4g_person_20261222:'||s.ref)%100<90 AND NOT EXISTS (SELECT 1 FROM {pq([held])} h WHERE h.ref=s.ref)""")
    return samples,held
def source(a):
    recent_only=a.mode=='recent'
    root,months,inv=inputs(a)
    bind(a.output/'manifest.json',dict(code=h(__file__),parent_run=a.parent_run,parent_G=h(G/'manifest.json'),parent_H=h(H/'manifest.json'),scope='ALL_AVAILABLE_2008_2026',source=str(root)))
    db=con(a);units=defaultdict(list)
    for u,c in months:
        if not recent_only or c>='202301':units[(u,c[:4])].append(c)
    samples,held=dev_selection(a,db)
    atomic(a.output/'inventory.json',dict(months=[dict(uf=u,comp=c,subs=sorted(s for s,v in fs.items() if v)) for (u,c),fs in sorted(inv.items())]))
    ready=private(a.output/'ready');bundle=private(a.output/'bundles');done=0
    try:
      for (u,y),cs in sorted(units.items(),key=lambda j:(-int(j[0][1]),0 if j[0][0] in ('GO','SP') else 1,j[0][0])):
        guard(a);key=u+'_'+y;out=private(bundle/key);m=ready/(key+'.json')
        fp=digest([h(__file__),u,y,[(c,months[u,c]) for c in sorted(cs)], [st(p) for p in samples+[held]]])
        if m.exists():
            z=rd(m);need(z['fp']==fp,'year checkpoint changed');verify(z['stats']);done+=1;continue
        zlist=[]
        for c in sorted(cs):
            complete(a,'I1_MONTH',active=u+'_'+c,units_done=done,units_planned=len(units))
            zlist.append(month_job(a,db,root,u,c,months[u,c],a.output/'private/month'/u/c,'devrefs'))
        paths=[p for z in zlist for p in z['profiles']]
        counts=[r for z in zlist for r in z['counts']]
        expected=sum(r['registros'] for r in counts)
        expected_ref=sum(r['registros'] for r in counts if r['sub']!='PA' and r['classe_base']=='ORIGINAL')
        # Limit hash/list aggregation memory for very large UF-years. The
        # monthly profiles are sorted by bucket, permitting Parquet pruning.
        shards=32 if expected>6_000_000 else 8 if expected>2_000_000 else 1
        sh=private(out/'shards')
        n1=n2=0
        for j in range(shards):
            guard(a)
            sf=private(sh/str(j));sm=sf/'done.json';sfp=digest([fp,shards,j])
            if reuse(sm,sfp):
                z=rd(sm);n1+=z['n1'];n2+=z['n2'];continue
            buckets=','.join(str(k) for k in range(j,BUCKETS,shards))
            run(db,f"""CREATE OR REPLACE TEMP TABLE annual AS SELECT lane,uf,sub,pcdt,procgrp,pid,
                         {summed()} FROM {pq(paths)} WHERE bucket IN ({buckets}) GROUP BY ALL""")
            z1,z2=db.execute("SELECT sum(n) FILTER(WHERE lane='EXP'),sum(n) FILTER(WHERE lane='REF_ORIGINAL') FROM annual").fetchone()
            n1+=z1 or 0;n2+=z2 or 0
            copy(db,sf/'pid_ano.parquet',f"""SELECT lane,uf,sub,pcdt,procgrp,pid,classe,n,n_month,span_month,n_auth,n_proc,n_cid,n_res,n_att,n_cnes,sex_m,sex_f,n_age,n_time_mismatch,blo,bhi FROM ({metrics_sql('annual')})""")
            copy(db,sf/'ref.parquet',f"""SELECT pid,{q(u)} uf,{q(y)} ano,hash(pid)%{BUCKETS} bucket,{summed()}
                       FROM annual WHERE lane='REF_ORIGINAL' GROUP BY pid""")
            copy(db,sf/'cohort.parquet',f"""SELECT pid,uf,{q(y)} ano,sub,pcdt,procgrp,hash(pid)%{BUCKETS} bucket,n
                            FROM annual WHERE lane='REF_ORIGINAL'""")
            finish_mark(sm,sfp,[sf/n for n in ('pid_ano.parquet','ref.parquet','cohort.parquet')],n1=z1 or 0,n2=z2 or 0)
            run(db,'DROP TABLE annual')
        need(n1==expected and n2==expected_ref,'annual conservation')
        for name in ('pid_ano.parquet','ref.parquet','cohort.parquet'):
            copy(db,out/name,'SELECT * FROM '+pq([sh/str(j)/name for j in range(shards)]))
        # Exact unweighted PID-year distributions, not the mean of UF or shard medians.
        ds=query(db,dist_sql(pq([out/'pid_ano.parquet'])))
        for r in ds:r['ano']=y
        tsv(out/'distribuicoes.tsv',ds);atomic(out/'counts.json',counts)
        fs=[out/x for x in ('pid_ano.parquet','ref.parquet','cohort.parquet','distribuicoes.tsv','counts.json')]
        public_transfer=[out/'ref.parquet',out/'cohort.parquet']
        atomic(m,dict(fp=fp,key=key,code=h(__file__),stats=[st(p) for p in fs],files=digest_info(public_transfer)))
        # Discard only I1-owned monthly profile intermediates after annual checkpoint.
        # Preserve adjacent sidecars; do not delete original G/H.
        for z in zlist:
            for p in z['profiles']:Path(p).unlink(missing_ok=True)
        shutil.rmtree(sh)  # Only completed, owned V5I year shards.
        done+=1;log('I1_YEAR_DONE',key,done,len(units),n1)
        if done%16==0:report_source(a)

      need(done==len(units),'I1 coverage')
      report_source(a)
      with (a.output/'distribuicoes.tsv').open() as px:boxes(a,list(csv.DictReader(px,delimiter='\t')))
      marker='I1_RECENT_DONE.json' if recent_only else 'I1_DONE.json'
      atomic(a.output/marker,dict(code=h(__file__),parent_run=a.parent_run,units=done))
      complete(a,'I1_RECENT_COMPLETE' if recent_only else 'I1_COMPLETE',units_done=done,units_planned=len(units))
    finally:
        try:report_source(a)
        finally:db.close()
def report_source(a):
    counts=[];dists=[]
    for p in sorted((a.output/'ready').glob('*.json')):
        z=rd(p);d=a.output/'bundles'/z['key'];counts+=rd(d/'counts.json')
        with (d/'distribuicoes.tsv').open() as fp:dists+=list(csv.DictReader(fp,delimiter='\t'))
    tsv(a.output/'classes_mensais.tsv',counts);tsv(a.output/'distribuicoes.tsv',dists)
    if counts:
        aa=defaultdict(int)
        for r in counts:aa[r['uf'],r['comp'][:4],r['sub'],r['pcdt'],r['procgrp'],r['classe_base'],r['classe_experimental']]+=r['registros']
        summary_counts(a,counts)
        tsv(a.output/'classes_ano.tsv',[dict(uf=k[0],ano=k[1],sub=k[2],pcdt=k[3],procgrp=k[4],classe_base=k[5],classe_experimental=k[6],registros=n) for k,n in sorted(aa.items())])
# ----- I2: exact national original-token consistency, reducing by PID shard -----
def ssh_text(cmd):
    return subprocess.run(SSH+['bureta',cmd],check=True,capture_output=True,text=True,timeout=90).stdout
def pull_bundle(a,key,kind='year'):
    need(re.fullmatch(r'[A-Z]{2}_20\d{2}',key) if kind=='year' else key in ('GO','SP'),'invalid bundle key')
    base=REMOTE if kind=='year' else REMOTE+'/routes'
    marker='ready' if kind=='year' else 'ready'
    folder=private(a.output/'private'/('input' if kind=='year' else 'route_input')/key);out=folder/'ready.json'
    tmp=folder/'ready.incoming'
    subprocess.run(SCP+[f'bureta:{base}/{marker}/{key}.json',str(tmp)],check=True,timeout=90)
    x=rd(tmp);need(x['key']==key and x['code']==h(__file__),'bundle provenance')
    expected={'ref.parquet','cohort.parquet'} if kind=='year' else {'anchor.parquet','target.parquet','params.json'}
    need(set(x['files'])==expected,'bundle scope')
    if out.exists():need(rd(out)==x,'bundle changed')
    for name,z in x['files'].items():
        p=folder/name
        if p.exists() and p.stat().st_size==z['size'] and h(p)==z['sha256']:continue
        guard(a);need(shutil.disk_usage(folder).free-z['size']>=180*10**9,'bundle disk headroom')
        t=folder/(name+'.incoming');subprocess.run(SCP+[f'bureta:{base}/bundles/{key}/{name}',str(t)],check=True,timeout=3600)
        need(t.stat().st_size==z['size'] and h(t)==z['sha256'],'bundle integrity');os.replace(t,p)
    os.replace(tmp,out);return folder
def qc_expr(rel):
    return f"""WITH x AS (SELECT *,list_count(month_list)::INTEGER n_month,list_count(procs)::INTEGER n_proc,
       list_count(cids)::INTEGER n_cid,list_count(auths)::INTEGER n_auth,list_count(resid)::INTEGER n_res,
       list_count(attend)::INTEGER n_att,list_count(cnes)::INTEGER n_cnes,
       list_count(list_distinct(list_transform(resid,lambda x: substr(x,1,2))))::INTEGER n_res_uf,
       list_count(resmonth)-list_count(list_distinct(list_transform(resmonth,lambda x: substr(x,1,6)))) extra_res_month,
       least(sex_m,sex_f)::DOUBLE/nullif(sex_m+sex_f,0) minority,
       coalesce(blo>bhi+1,false) age_incompatible,sex_m>0 AND sex_f>0 sex_mixed
       FROM {rel}), y AS (SELECT *,coalesce(minority>=0.4 AND least(sex_m,sex_f)>=2,false) sex_balanced,
       (sex_mixed OR n_res_uf>2 OR n_proc>=15 OR n_cid>=10) flag_ferre_geral,
       (sex_mixed OR n_res_uf>1 OR n_proc>=8 OR n_cid>=6) flag_ferre_onco
       FROM x)
       SELECT *,CASE WHEN age_incompatible OR sex_balanced THEN 'INCONSISTENTE_SINAL_FORTE'
          WHEN sex_mixed OR extra_res_month>0 OR n_res_uf>2 OR n_proc>=15 OR n_cid>=10 THEN 'REVISAR'
          WHEN n_month<{QC_MIN_MONTHS} OR n_age<2 OR sex_m+sex_f<2 OR n_res=0 THEN 'CURTA_OU_EVIDENCIA_INSUF'
          ELSE 'CONSISTENTE_OBSERVADA' END ref_qc FROM y"""
def qc_profile(db,folder,bucket,refpaths,cohortpaths,a,fp):
    marker=folder/'done.json'
    if reuse(marker,fp):return
    r=pq(refpaths);c=pq(cohortpaths)
    # National grouping across source UFs. Residence UFs measured separately.
    run(db,f"""CREATE OR REPLACE TEMP TABLE ry AS SELECT pid,ano,count(DISTINCT uf)::INTEGER n_uf_fonte,
       {summed()} FROM {r} GROUP BY pid,ano""")
    run(db,'CREATE OR REPLACE TEMP TABLE yq AS '+qc_expr('ry'))
    scopes={'HIST_2008_2026':"TRUE",'HIST_2015_2026':"ano>='2015'",'REFERENCIA_2015_2024':"ano BETWEEN '2015' AND '2024'"}
    if a.mode=='iq-recent':scopes={'RECENTE_2023_2026':"TRUE"}
    history=[]
    for name,where in scopes.items():
        guard(a)
        run(db,f"""CREATE OR REPLACE TEMP TABLE rh AS SELECT pid,count(DISTINCT uf)::INTEGER n_uf_fonte,{summed()}
             FROM {r} WHERE {where} GROUP BY pid""")
        p=folder/(name+'.parquet');copy(db,p,f"SELECT {q(name)} escopo,* FROM ({qc_expr('rh')})");history.append(p)
        run(db,'DROP TABLE rh')
    hp=folder/'historico.parquet';copy(db,hp,'SELECT * FROM '+pq(history))
    for p in history:p.unlink()
    yp=folder/'anual.parquet';copy(db,yp,'SELECT * FROM yq')
    # Cohort-level exact counts; overlapping PCDTs cannot be summed to people.
    cols="""count(*)::BIGINT pids,sum(c.n)::BIGINT registros,
      count(*) FILTER(WHERE q.age_incompatible)::BIGINT idade_incomp,
      count(*) FILTER(WHERE q.sex_mixed)::BIGINT sexo_misto,
      count(*) FILTER(WHERE q.sex_balanced)::BIGINT sexo_equilibrado,
      count(*) FILTER(WHERE q.extra_res_month>0)::BIGINT residencia_mes_multipla,
      count(*) FILTER(WHERE q.n_res_uf>1)::BIGINT residencia_multi_uf,
      count(*) FILTER(WHERE q.n_uf_fonte>1)::BIGINT fonte_multi_uf,
      count(*) FILTER(WHERE q.flag_ferre_geral)::BIGINT flag_ferre_geral,
      count(*) FILTER(WHERE q.flag_ferre_onco)::BIGINT flag_ferre_onco"""
    yrows=query(db,f"""SELECT 'ANUAL_NACIONAL' escopo,c.uf,c.ano,c.sub,c.pcdt,c.procgrp,q.ref_qc,{cols}
                     FROM {c} c JOIN yq q USING(pid,ano) GROUP BY ALL""")
    hrows=query(db,f"""SELECT q.escopo,c.uf,c.ano,c.sub,c.pcdt,c.procgrp,q.ref_qc,{cols}
                     FROM {c} c JOIN {pq([hp])} q USING(pid)
                     WHERE (escopo IN ('RECENTE_2023_2026','HIST_2008_2026') OR (escopo='HIST_2015_2026' AND c.ano>='2015')
                       OR (escopo='REFERENCIA_2015_2024' AND c.ano BETWEEN '2015' AND '2024')) GROUP BY ALL""")
    nq=query(db,f"""SELECT 'ANUAL_NACIONAL' escopo,ano,ref_qc,count(*)::BIGINT pids,sum(n)::BIGINT registros,
                    count(*) FILTER(WHERE n_res_uf>1)::BIGINT residencia_multi_uf,
                    count(*) FILTER(WHERE n_uf_fonte>1)::BIGINT fonte_multi_uf FROM yq GROUP BY ALL
                  UNION ALL SELECT escopo,'ALL',ref_qc,count(*)::BIGINT,sum(n)::BIGINT,
                    count(*) FILTER(WHERE n_res_uf>1)::BIGINT,count(*) FILTER(WHERE n_uf_fonte>1)::BIGINT FROM {pq([hp])} GROUP BY ALL""")
    need(sum(x['registros'] for x in yrows)==db.execute(f'SELECT coalesce(sum(n),0) FROM {c}').fetchone()[0],'national cohort conservation')
    atomic(folder/'cohort.json',yrows+hrows);atomic(folder/'national.json',nq)
    finish_mark(marker,fp,[yp,hp,folder/'cohort.json',folder/'national.json'])
    log('I2_SHARD_DONE',bucket,len(yrows),len(hrows))
def report_quality(a):
    keys=('escopo','uf','ano','sub','pcdt','procgrp','ref_qc')
    for file,keys0,out in [('cohort.json',keys,'referencia_pcdt.tsv'),('national.json',('escopo','ano','ref_qc'),'referencia_nacional.tsv')]:
        agg={}
        for p in sorted((a.output/'private/qc').glob('*/done.json')):
            for r in rd(p.parent/file):
                k=tuple(r[x] for x in keys0)
                if k not in agg:agg[k]={x:r[x] for x in keys0}
                for x,n in r.items():
                    if x not in keys0:agg[k][x]=agg[k].get(x,0)+n
        tsv(a.output/out,[agg[k] for k in sorted(agg)])
def cohort_summary(census,reference,destination,recent):
    # Descriptive coverage screen, not a calibrated probability of identity.
    kfields=('uf','ano','sub','pcdt','procgrp')
    agg=defaultdict(lambda:[0,0,0,0])
    scopes={'ANUAL_NACIONAL','RECENTE_2023_2026' if recent else 'HIST_2015_2026'}
    with reference.open() as fp:
        for r in csv.DictReader(fp,delimiter='\t'):
            if r['escopo'] not in scopes:continue
            k=tuple(r[x] for x in kfields)+(r['escopo'],)
            n=int(r['registros']);v=agg[k]
            v[0]+=n
            if r['ref_qc']=='CONSISTENTE_OBSERVADA':v[1]+=n
            elif r['ref_qc']=='INCONSISTENTE_SINAL_FORTE':v[2]+=n
            else:v[3]+=n
    out=[]
    with census.open() as fp:
      for r in csv.DictReader(fp,delimiter='\t'):
        if recent and r['ano']<'2023':continue
        k=tuple(r[x] for x in kfields)
        n=int(r['registros']);orig=int(r['base_ORIGINAL']);c=int(r['base_C'])
        for scope in sorted(scopes):
            if scope=='HIST_2015_2026' and r['ano']<'2015':continue
            if r['sub']=='PA':
                measured=consistent=strong=other=None
                cat='PA_ADMIN_AUDITORIA_PENDENTE'
            else:
                measured,consistent,strong,other=agg[k+(scope,)]
                need(measured==orig and consistent+strong+other==measured,'cohort original conservation '+str(k)+' '+scope)
                cat=('PRIORIDADE_CQ_COBERTURA_ORIGINAL_80' if n and consistent/n>=.8 else
                     'REVISAR_RECUPERACAO_C' if n and (orig+c)/n>=.8 else 'COBERTURA_ORIGINAL_INSUFICIENTE')
            out.append(dict(**{x:r[x] for x in kfields},escopo=scope,registros=n,originais=orig,recuperaveis_C=c,
                candidatos_M=int(r['exp_M']),grupos_G=int(r['exp_G']),episodios_S=int(r['exp_S']),isolados_U=int(r['exp_U']),
                original_avaliado=measured,original_consistente=consistent,original_sinal_forte=strong,original_revisao_ou_curto=other,
                pct_admin_condicional=100*(orig+c)/n if n else None,
                pct_original_consistente=100*consistent/n if n and consistent is not None else None,
                triagem=cat,homologado=False))
    tsv(destination,out)
    log('I2_COHORT_SCREEN',len(out),sum(r['triagem']=='PRIORIDADE_CQ_COBERTURA_ORIGINAL_80' for r in out))

def make_cohort_report(a,work,recent):
    p=private(a.output/'private')/('census_recent.tsv' if recent else 'census_full.tsv')
    temp=p.with_suffix('.incoming')
    subprocess.run(SCP+[f'bureta:{REMOTE}/resumo_uf_pcdt_ano.tsv',str(temp)],check=True,timeout=300)
    os.replace(temp,p)
    cohort_summary(p,work/'referencia_pcdt.tsv',a.output/('triagem_coortes_recente.tsv' if recent else 'triagem_coortes.tsv'),recent)

def shard_input_year(a,db,y,folders):
    # Work is incremental while the other host reads the native source. The
    # exact same partitioned inputs are reused by the recent and full I2.
    base=private(a.output/'private/year_sharded')/y
    mark=base/'done.json'
    fp=digest([h(__file__),a.parent_run,[(k,h(v/'ready.json')) for k,v in sorted(folders.items())]])
    if reuse(mark,fp):return base
    guard(a);tmp=base.with_name(y+'.tmp')
    if tmp.exists():shutil.rmtree(tmp)
    tmp.mkdir(mode=0o700)
    for n in ('ref','cohort'):
        paths=[v/(n+'.parquet') for v in folders.values()]
        guard(a)
        run(db,f"COPY (SELECT * FROM {pq(paths)}) TO {q(tmp/n)} (FORMAT PARQUET,COMPRESSION ZSTD,PARTITION_BY (bucket))")
    if base.exists():shutil.rmtree(base)
    os.replace(tmp,base)
    finish_mark(mark,fp,sorted(base.rglob('*.parquet')))
    log('I2_YEAR_SHARDED',y,len(folders))
    return base

def quality(a):
    recent=a.mode=='iq-recent'
    parent_marker='I1_RECENT_DONE.json' if recent else 'I1_DONE.json'
    work=private(a.output/'recent_qc') if recent else a.output
    complete(a,'I2_WAIT_I1_RECENT' if recent else 'I2_WAIT_I1')
    folders={};years={}
    db=con(a)
    try:
        while True:
            guard(a)
            s=ssh_text(f"find {REMOTE}/ready -maxdepth 1 -name '*.json' -printf '%f\\n' 2>/dev/null; echo __STATUS__; cat {REMOTE}/{parent_marker} 2>/dev/null || true; echo __WORKER__; cat {REMOTE}/status.json 2>/dev/null || true")
            ls,t=s.split('__STATUS__',1);t,ws=t.split('__WORKER__',1)
            for name in sorted(set(ls.splitlines()),key=lambda x:(x[-9:-5],x),reverse=True):
                if not re.fullmatch(r'[A-Z]{2}_20\d{2}\.json',name):continue
                key=name[:-5]
                if recent and key[-4:]<'2023':continue
                if key not in folders:
                    folders[key]=pull_bundle(a,key)
                    complete(a,'I2_PULL',units_done=len(folders),years_sharded=len(years),active=key)
            grouped=defaultdict(dict)
            for k,v in folders.items():grouped[k[-4:]][k]=v
            for y,fs in sorted(grouped.items(),reverse=True):
                if y not in years and len(fs)==len(UF):
                    years[y]=shard_input_year(a,db,y,fs)
                    complete(a,'I2_SHARD_INPUT',units_done=len(folders),years_sharded=len(years),active=y)
            if t.strip():
                p=json.loads(t);need(p['parent_run']==a.parent_run and p['code']==h(__file__),'I1 completion provenance')
                if len(folders)<p['units']:
                    time.sleep(5);continue
                need(len(folders)==p['units'],'I1 bundle coverage')
                for y,fs in grouped.items():
                    if y not in years:years[y]=shard_input_year(a,db,y,fs)
                break
            if ws.strip():
                sw=json.loads(ws)
                if sw.get('run_id')==a.run_id and sw.get('mode') in ('recent','source'):
                    need(sw.get('status') not in ('V5I_FAILED','V5I_BUDGET_STOP'),'I1 source stopped')
            time.sleep(60)
        fp=digest([h(__file__),a.parent_run,[(k,h(v/'ready.json')) for k,v in sorted(folders.items())]])
        bind(work/'manifest.json',dict(code=h(__file__),parent_run=a.parent_run,input_fp=fp,scope='ORIGINAL_APAC_RECENT_2023_2026' if recent else 'ORIGINAL_APAC_ONLY'))
        for j in range(BUCKETS):
            guard(a);complete(a,'I2_NATIONAL_RECENT' if recent else 'I2_NATIONAL',shards_done=j,shards_planned=BUCKETS,active=str(j))
            r=sorted(p for yr in years.values() for p in (yr/'ref'/f'bucket={j}').glob('*.parquet'))
            c=sorted(p for yr in years.values() for p in (yr/'cohort'/f'bucket={j}').glob('*.parquet'))
            need(bool(r)==bool(c),'shard mismatch')
            if r:qc_profile(db,private(work/'private/qc'/str(j)),j,r,c,a,digest([fp,j]))
        report_quality(SimpleNamespace(output=work))
        if recent:
            for f1 in ('referencia_pcdt','referencia_nacional'):
                dest=a.output/(f1+'_recente.tsv');tmp=dest.with_suffix('.tmp')
                shutil.copyfile(work/(f1+'.tsv'),tmp);os.replace(tmp,dest)
        # Independent triage report: coverage of original records with
        # observable consistency; C and PA not automatically promoted.
        try:make_cohort_report(a,work,recent)
        except Exception as e:
            log('I2_COHORT_SCREEN_FAILED',type(e).__name__,str(e))
            atomic(a.output/('triagem_recente_erro.json' if recent else 'triagem_erro.json'),dict(error_type=type(e).__name__,scope='TRIAGE_NOT_AVAILABLE',production_ready=False))
        atomic(a.output/('I2_RECENT_DONE.json' if recent else 'I2_DONE.json'),dict(code=h(__file__),parent_run=a.parent_run,units=len(folders),shards=BUCKETS))
        complete(a,'I2_RECENT_COMPLETE' if recent else 'I2_COMPLETE',shards_done=BUCKETS,shards_planned=BUCKETS)
    finally:
        try:
            report_quality(SimpleNamespace(output=work))
            if recent:
                for f1 in ('referencia_pcdt','referencia_nacional'):
                    dest=a.output/(f1+'_recente.tsv');tmp=dest.with_suffix('.tmp')
                    shutil.copyfile(work/(f1+'.tsv'),tmp);os.replace(tmp,dest)
        finally:db.close()

# ----- I3: sliding window administrative concordance / eligible recovery -----
def adjacent_metrics(db,targets,evidence,c,u,availability):
    # Physical source window and attendance competence must agree. Prospective
    # also requires movement <= target; unknown movement is NOT presumed observed.
    run(db,f"""CREATE OR REPLACE TEMP TABLE tar3 AS SELECT row_number() OVER(ORDER BY authid,sub,pcdt,procgrp,sx,blo,bhi,truth,regime) gid,* FROM {targets}""")
    run(db,f'CREATE OR REPLACE TEMP TABLE ev3 AS SELECT * FROM {evidence}')
    # Only a unanimous, nonconflicting original key-month enters the DEV
    # concordance denominator. Entire target key-month excluded from votes.
    run(db,"""DELETE FROM tar3 t WHERE regime='MASKED_DEV_KEY_MONTH' AND NOT EXISTS (
        SELECT 1 FROM ev3 e WHERE e.authid=t.authid AND e.comp=t.comp GROUP BY e.authid
        HAVING count(DISTINCT ref)=1 AND min(ref)=t.truth AND NOT coalesce(bool_or(invalid),false)
           AND coalesce(bit_or(nullif(sx,0)),0)<>3)""")
    lo=f.mi(c);start=f"{c[:4]}-{c[4:]}-01"
    rows=[]
    for time_mode in ('RETRO','AS_OF'):
      for route,k in (('C0',0),('C1',1),('C2',2),('CV',2)):
        low=mstr(lo-k);high=c if time_mode=='AS_OF' else mstr(lo+k)
        required=[mstr(x) for x in range(f.mi(low),f.mi(high)+1)]
        ok=all(set(SUBS)<=set(availability.get(z,[])) for z in required)
        time_gate=f" AND regexp_full_match(e.mvm,'[0-9]{{4}}(0[1-9]|1[0-2])') AND e.mvm<={q(c)}" if time_mode=='AS_OF' else ''
        # Any conflicting/invalid token or sex/birth evidence within the window
        # vetoes a link. For CV, source interval must actually overlap attendance.
        validity=f" AND e.dt0 IS NOT NULL AND e.dt1 IS NOT NULL AND e.dt0<=e.dt1 AND date_diff('month',e.dt0,e.dt1)<=3 AND e.dt0<=last_day(DATE {q(start)}) AND e.dt1>=DATE {q(start)}" if route=='CV' else ''
        fam="((t.procgrp='0604' AND e.sub='AM' AND e.procgrp='0604') OR (t.procgrp='0304' AND e.sub IN ('AQ','AR') AND e.procgrp='0304') OR (t.sub=e.sub AND t.procgrp=e.procgrp))"
        sql=f"""WITH votes AS (SELECT t.gid,count(DISTINCT e.ref) nref,min(e.ref) ref,
          coalesce(bool_or(e.invalid),false) invalid,
          coalesce(bit_or(nullif(e.sx,0)),0) sm,
          max(e.blo) blo,min(e.bhi) bhi,
          coalesce(bool_or(e.ref IS NOT NULL AND {fam}{validity}),false) corroborated
          FROM tar3 t LEFT JOIN ev3 e ON t.authid=e.authid AND e.comp BETWEEN {q(low)} AND {q(high)}
            AND (t.regime='UNRESOLVED' OR e.comp<>t.comp){time_gate} GROUP BY t.gid),
          x AS (SELECT t.*,v.ref,v.nref,v.invalid,
          (v.sm=3 OR (t.sx>0 AND v.sm>0 AND t.sx<>v.sm)) sex_conflict,
          coalesce(greatest(v.blo,t.blo)>least(v.bhi,t.bhi)+1,false) age_conflict,v.corroborated
          FROM tar3 t JOIN votes v USING(gid)),
          y AS (SELECT *,({str(ok).lower()} AND nref=1 AND NOT invalid AND NOT sex_conflict AND NOT age_conflict AND corroborated) accepted FROM x)
          SELECT sub,pcdt,procgrp,regime,count(*)::BIGINT grupos,sum(n)::BIGINT registros,
            count(*) FILTER(WHERE accepted)::BIGINT grupos_aceitos,
            coalesce(sum(n) FILTER(WHERE accepted),0)::BIGINT registros_aceitos,
            count(*) FILTER(WHERE accepted AND truth IS NOT NULL AND ref=truth)::BIGINT grupos_concordantes,
            count(*) FILTER(WHERE accepted AND truth IS NOT NULL AND ref<>truth)::BIGINT grupos_discordantes,
            count(*) FILTER(WHERE nref>1 OR invalid)::BIGINT veto_token,
            count(*) FILTER(WHERE sex_conflict)::BIGINT veto_sexo,count(*) FILTER(WHERE age_conflict)::BIGINT veto_idade,
            count(*) FILTER(WHERE NOT corroborated)::BIGINT sem_corroboracao,
            count(*) FILTER(WHERE nref=0)::BIGINT sem_ref FROM y GROUP BY ALL"""
        for r in query(db,sql):rows.append(dict(uf=u,comp=c,modo=time_mode,rota=route,janela_completa=ok,**r))
    return rows
def adjacent(a):
    mk=a.output/'I1_RECENT_DONE.json'
    if not mk.is_file():mk=a.output/'I1_DONE.json'
    need(mk.is_file(),'I1 recent not complete')
    z=rd(mk);need(z['parent_run']==a.parent_run and z['code']==h(__file__),'I1 wrong parent/code')
    inv=defaultdict(dict)
    for x in rd(a.output/'inventory.json')['months']:inv[x['uf']][x['comp']]=x['subs']
    db=con(a);units=[]
    for u in sorted(UF):
      for c in MONTHS:
        if c<'202401':continue
        tar=sorted((a.output/'private/adj'/u/c).glob('*_t.parquet'))
        if tar:units.append((u,c,tar))
    try:
      for i,(u,c,tar) in enumerate(units):
        guard(a);dest=private(a.output/'private/adj_result'/u/c);mark=dest/'done.json'
        ev=[p for j in range(f.mi(c)-2,f.mi(c)+3) for p in sorted((a.output/'private/adj'/u/mstr(j)).glob('*_e.parquet'))]
        fp=digest([h(__file__),[st(p) for p in tar+ev],inv[u]])
        if reuse(mark,fp):continue
        complete(a,'I3_ADJACENT',active=u+'_'+c,adj_done=i,adj_planned=len(units))
        if not ev:
            run(db,"CREATE OR REPLACE TEMP TABLE empty_e(authid VARCHAR,comp VARCHAR,sub VARCHAR,procgrp VARCHAR,ref VARCHAR,invalid BOOLEAN,sx INTEGER,blo INTEGER,bhi INTEGER,dt0 DATE,dt1 DATE,mvm VARCHAR,n BIGINT)")
        rs=adjacent_metrics(db,pq(tar),pq(ev) if ev else 'empty_e',c,u,inv[u])
        atomic(dest/'metrics.json',rs);finish_mark(mark,fp,[dest/'metrics.json'])
        log('I3_MONTH',u,c,len(rs))
      report_adj(a);atomic(a.output/'I3_DONE.json',dict(code=h(__file__),parent_run=a.parent_run,units=len(units)))
      complete(a,'I3_COMPLETE',adj_done=len(units),adj_planned=len(units))
    finally:report_adj(a);db.close()
def report_adj(a):
    rs=[]
    for p in sorted((a.output/'private/adj_result').glob('*/*/done.json')):rs+=rd(p.parent/'metrics.json')
    tsv(a.output/'adjacencias_mensal.tsv',rs)
    if rs:
        keys=('uf','ano','sub','pcdt','procgrp','regime','modo','rota','janela_completa')
        agg={}
        for r in rs:
            r=dict(r,ano=r['comp'][:4]);k=tuple(r[x] for x in keys)
            if k not in agg:agg[k]={x:r[x] for x in keys}
            for x,n in r.items():
                if x not in keys and x!='comp':agg[k][x]=agg[k].get(x,0)+n
        tsv(a.output/'adjacencias_ano.tsv',[agg[k] for k in sorted(agg)])
# ----- I4: route ablation on frozen V3 DEV sample and historical references -----
KEYCOLS='ref,sx,blo,bhi,first_mun,last_mun,first_cnes,last_cnes,meds,cids,regimens,dose_patterns,flows'
def checked_v2(p):
    z=rd(p.parent/'done.json');need(z['digest']==rd(V2/'manifest.json')['digest'] and z['files'].get(p.name)==p.stat().st_size,'bad V2 input');return st(p)
def route_prepare(a,db):
    d=private(a.output/'routes');ready=private(d/'ready');bundles=private(d/'bundles')
    v2=rd(V2/'reports/final.json');v3=rd(V3/'reports/final.json')
    need(v2['status']==v3['status']=='FINALIZADO' and v2['aplicados']==v3['aplicados']==0,'V2/V3 not final')
    cfg=rd(V3/'manifest.json')['config']
    params=dict(broad_freq=int(cfg['broad_freq']),strong_freq=int(cfg['strong_freq']),k=[1,24,48,96,192],sample_cap=15000,anchor='A_201901_202112',target='T_202307_202312',rank='COMMON_RANK',source='V2/V3 exposed DEV only')
    need(1<=params['broad_freq']<=128 and 1<=params['strong_freq']<=128,'blocking frequency')
    held=V3/'private/reserve/heldout.parquet'
    for u in ('GO','SP'):
        guard(a);complete(a,'I4_PREPARE_INPUT',active=u)
        out=private(bundles/u);mk=ready/(u+'.json')
        ap=[V2/'private'/f"ep_{params['anchor']}_{u}_{j:02d}"/'episodios.parquet' for j in range(16)]
        tp=[V2/'private'/f"ep_{params['target']}_{u}_{j:02d}"/'episodios.parquet' for j in range(16)]
        aa=[V2/'private'/f"audit_{params['anchor']}_{j:02d}"/'auditoria.parquet' for j in range(8)]
        ta=[V2/'private'/f"audit_{params['target']}_{j:02d}"/'auditoria.parquet' for j in range(8)]
        sm={z:V3/'private'/f'sample_{z}_{u}'/'targets.parquet' for z in ('GATE','CAL')}
        sources=[checked_v2(p) for p in ap+tp+aa+ta]+[st(p) for p in list(sm.values())+[held]]
        fp=digest([h(__file__),params,sources])
        if mk.exists():
            z=rd(mk);need(z['fp']==fp,'route input changed');verify(z['stats']);continue
        copy(db,out/'anchor.parquet',f"""SELECT {','.join('e.'+x for x in KEYCOLS.split(','))}
             FROM {pq(ap)} e JOIN {pq(aa)} g USING(ref) WHERE g.ok AND e.ref IS NOT NULL
             AND hash('v4g_person_20261222:'||e.ref)%100<90
             AND NOT EXISTS(SELECT 1 FROM {pq([held])} h WHERE h.ref=e.ref)""")
        parts=[]
        for role,p in sm.items():
            parts.append(f"""(SELECT {q(role)} role,e.eid,{','.join('e.'+x for x in KEYCOLS.split(','))}
               FROM {pq(tp)} e JOIN {pq([p])} s ON e.eid=s.eid AND e.ref=s.ref
               JOIN {pq(ta)} g ON e.ref=g.ref WHERE g.ok
               AND hash('v4g_person_20261222:'||e.ref)%100<90
               AND NOT EXISTS(SELECT 1 FROM {pq([held])} h WHERE h.ref=e.ref)
               QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v5i_episode:'||e.eid),e.eid)=1
               ORDER BY hash('v5i_sample:'||e.ref),e.ref LIMIT {params['sample_cap']})""")
        copy(db,out/'target.parquet',' UNION ALL '.join(parts))
        n,nd,ne=db.execute(f"SELECT count(*),count(DISTINCT ref),count(DISTINCT eid) FROM {pq([out/'target.parquet'])}").fetchone()
        need(n==nd==ne and n>0,'DEV target grain / overlap')
        atomic(out/'params.json',params);verify(sources)
        fs=[out/x for x in ('anchor.parquet','target.parquet','params.json')]
        atomic(mk,dict(fp=fp,key=u,code=h(__file__),stats=[st(p) for p in fs],files=digest_info(fs)))
        log('I4_INPUT_READY',u,n,sum(p.stat().st_size for p in fs))
    atomic(a.output/'I4_INPUT_DONE.json',dict(code=h(__file__),parent_run=a.parent_run))
def key_sql(table,idcol,expand):
    # Same five V2 and eight V3 key definitions (the original list caps,
    # sex, approximate birth year and +/-1 year target expansion).
    M="unnest(list_distinct(list_filter([first_mun,last_mun],lambda x:x IS NOT NULL))) t(x)"
    C="unnest(list_distinct(list_filter([first_cnes,last_cnes],lambda x:x IS NOT NULL))) t(x)"
    def un(col,n,alias='u(y)'):return f'unnest(list_slice({col},1,{n})) {alias}'
    v=[('MC','x||\':\'||y',M+','+C.replace('t(x)','u(y)')),
       ('MD','x||\':\'||y',M+','+un('meds',3)),('CD','x||\':\'||y',C+','+un('cids',3)),
       ('CM','x||\':\'||y',C+','+un('meds',3)),('FR','x||\':\'||y',un('flows',3,'t(x)')+','+un('regimens',3)),
       ('MRG','x||\':\'||y',M+','+un('regimens',3)),('CRG','x||\':\'||y',C+','+un('regimens',3)),
       ('MDO','x||\':\'||y',M+','+un('dose_patterns',3)),('CDO','x||\':\'||y',C+','+un('dose_patterns',3)),
       ('MMC','x||\':\'||y||\':\'||z',M+','+un('meds',2)+','+un('cids',2,'w(z)')),
       ('CMC','x||\':\'||y||\':\'||z',C+','+un('meds',2)+','+un('cids',2,'w(z)')),
       ('FCD','x||\':\'||z',un('flows',3,'t(x)')+','+un('cids',2,'w(z)')),
       ('RGD','x||\':\'||y',un('regimens',3,'t(x)')+','+un('dose_patterns',3))]
    union=' UNION ALL '.join(f"SELECT id,{q(r)} rota,sx,byear,{expr} valor FROM src,{j}" for r,expr,j in v)
    exp="CROSS JOIN (VALUES (-1),(0),(1)) d(delta)" if expand else "CROSS JOIN (VALUES (0)) d(delta)"
    return f"""WITH src AS (SELECT {idcol} id,sx,cast(floor((blo+bhi)/24.0) AS INTEGER) byear,first_mun,last_mun,first_cnes,last_cnes,meds,cids,regimens,dose_patterns,flows
      FROM {table} WHERE sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL),k AS ({union})
      SELECT DISTINCT id,rota,rota||':'||sx::VARCHAR||':'||(byear+delta)::VARCHAR||':'||valor chave
      FROM k {exp} WHERE valor IS NOT NULL"""
def route_case(db,subset,case,rank,ks):
    filt=','.join(q(r) for r in subset)
    b="('MC','MD','CD','CM','FR')"
    run(db,f"""CREATE OR REPLACE TEMP TABLE pool AS SELECT eid,ref,bg,count(*)::INTEGER routes,sum(keys)::INTEGER nkeys,min(rarity)::BIGINT rarity,
       count(*) FILTER(WHERE rota NOT IN {b})::INTEGER strong_routes,count(*) FILTER(WHERE rota IN {b})::INTEGER broad_routes,
       coalesce(min(rarity) FILTER(WHERE rota NOT IN {b}),999)::BIGINT strong_rarity
       FROM hits WHERE rota IN ({filt}) GROUP BY eid,ref,bg""")
    if rank=='V3_ORIGINAL_TIER':
        sel="""WITH p AS (SELECT *,CASE WHEN bg<=2 AND (strong_rarity<=32 OR (broad_routes>=3 AND rarity<=16)) THEN 1
             WHEN strong_routes>0 OR broad_routes>=2 OR rarity<=8 THEN 2 ELSE 3 END tier FROM pool),
             z AS (SELECT *,min(tier) OVER(PARTITION BY eid) best_tier FROM p)
             SELECT *,row_number() OVER(PARTITION BY eid ORDER BY tier,bg,strong_routes DESC,routes DESC,nkeys DESC,rarity,ref) rn FROM z WHERE tier=best_tier"""
    else:
        sel="""SELECT *,row_number() OVER(PARTITION BY eid ORDER BY routes DESC,nkeys DESC,rarity,bg,ref) rn FROM pool"""
    run(db,'CREATE OR REPLACE TEMP TABLE ranks AS '+sel)
    out=[]
    for k in ks:
        x=query(db,f"""WITH p AS (SELECT r.eid,count(*)::BIGINT n,min(rn) FILTER(WHERE r.ref=t.ref AND t.known) hit
            FROM ranks r JOIN tar t USING(eid) GROUP BY r.eid),
            b AS (SELECT p.eid,count(*)::BIGINT n,coalesce(bool_or(p.ref=t.ref AND t.known),false) hit FROM pool p JOIN tar t USING(eid) GROUP BY p.eid)
            SELECT reason,count(*)::BIGINT groups,count(*) FILTER(WHERE coalesce(p.n,0)>0)::BIGINT with_candidate,
              count(*) FILTER(WHERE coalesce(b.hit,false))::BIGINT hit_before_cut,
              count(*) FILTER(WHERE p.hit<={k})::BIGINT hit_at_k,
              coalesce(sum(least(coalesce(p.n,0),{k})),0)::BIGINT returned_pairs,
              coalesce(sum(b.n),0)::BIGINT compatible_pairs,avg(coalesce(b.n,0)) mean_pool,
              median(coalesce(b.n,0)) median_pool,count(*) FILTER(WHERE coalesce(p.n,0)>{k})::BIGINT truncated
              FROM tar t LEFT JOIN p USING(eid) LEFT JOIN b USING(eid) GROUP BY reason""")
        for r in x:out.append(dict(case=case,ranking=rank,k=k,**r,recall=(r['hit_at_k']/r['groups'] if r['reason']=='KNOWN' and r['groups'] else None)))
    return out
def wilson(k,n,z=2.241402727604946):
    # Approximate score bounds; four one-sided diagnostic components,
    # Bonferroni 0.05. Not a finite-sample or post-selection guarantee.
    if not n:return (None,None)
    p=k/n;d=1+z*z/n;m=(p+z*z/(2*n))/d
    w=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d
    return max(0,m-w),min(1,m+w)

def ppv(r,w,f,p):
    if any(x is None for x in (r,w,f)):return None
    d=p*(r+w)+(1-p)*f
    return p*r/d if d else None

def screen_policies(db,u,role):
    # Fixed predeclared grid. Candidate and distractor universe unchanged.
    # Applied to ALL13 COMMON_RANK only, never selected on CAL.
    tuples=list(itertools.product((1,2,3,4,6,8),(1,2,4,12,48,999999999),(1,2,4,8,16,32,128),(0,1,2),(0,2,6)))
    values=','.join('('+','.join(map(str,x))+')' for x in tuples)
    run(db,"""CREATE OR REPLACE TEMP TABLE head AS
      SELECT eid,count(*)::BIGINT n,
        max(ref) FILTER(WHERE rn=1) top_ref,
        max(routes) FILTER(WHERE rn=1) nr,
        coalesce(max(routes) FILTER(WHERE rn=2),0) nr2,
        min(rarity) FILTER(WHERE rn=1) rar,
        min(bg) FILTER(WHERE rn=1) birth_gap
      FROM ranks GROUP BY eid""")
    totals=query(db,"SELECT reason,count(*)::BIGINT n FROM tar GROUP BY reason")
    ns={x['reason']:x['n'] for x in totals};known=ns.get('KNOWN',0);natural=ns.get('NATURAL',0);masked=ns.get('MASKED',0)
    # Only top-ranked compatible candidates contribute. All targets, including
    # zero-candidate episodes, remain in the denominators.
    rs=query(db,f"""WITH grid AS (SELECT * FROM (VALUES {values}) g(min_routes,max_pool,max_rarity,min_margin,max_birth_gap)),
    a AS (SELECT g.*,t.reason,t.ref,h.top_ref
          FROM grid g JOIN head h ON h.nr>=g.min_routes AND h.n<=g.max_pool AND h.rar<=g.max_rarity
             AND h.nr-h.nr2>=g.min_margin AND h.birth_gap<=g.max_birth_gap
          JOIN tar t USING(eid)),
    counts AS (SELECT min_routes,max_pool,max_rarity,min_margin,max_birth_gap,
          count(*)::BIGINT accepted,
          count(*) FILTER(WHERE reason='KNOWN' AND top_ref=ref)::BIGINT correct,
          count(*) FILTER(WHERE reason='KNOWN' AND top_ref<>ref)::BIGINT wrong_known,
          count(*) FILTER(WHERE reason='NATURAL')::BIGINT wrong_natural,
          count(*) FILTER(WHERE reason='MASKED')::BIGINT wrong_masked FROM a GROUP BY 1,2,3,4,5)
    SELECT g.*,coalesce(accepted,0)::BIGINT accepted,coalesce(correct,0)::BIGINT correct,
       coalesce(wrong_known,0)::BIGINT wrong_known,coalesce(wrong_natural,0)::BIGINT wrong_natural,
       coalesce(wrong_masked,0)::BIGINT wrong_masked FROM grid g LEFT JOIN counts USING(min_routes,max_pool,max_rarity,min_margin,max_birth_gap)""")
    out=[]
    for x in rs:
        a,c,w,n,m=(x[k] for k in ('accepted','correct','wrong_known','wrong_natural','wrong_masked'))
        need(a==c+w+n+m,'policy conservation')
        r=c/known if known else None;wa=w/known if known else None
        fn=n/natural if natural else None;fm=m/masked if masked else None
        fpr=max(fn,fm) if fn is not None and fm is not None else None
        lo=wilson(c,known)[0];wu=wilson(w,known)[1];nu=wilson(n,natural)[1];mu=wilson(m,masked)[1]
        fu=max(nu,mu) if nu is not None and mu is not None else None
        prec=c/a if a else None;pl=wilson(c,a,1.959963984540054)[0]
        bound=ppv(lo,wu,fu,.05)
        strict=bool(prec is not None and prec>=.995 and pl>=.99 and bound is not None and bound>=.99)
        out.append(dict(uf=u,role=role,known=known,natural_unknown=natural,masked_unknown=masked,**x,
             precision=prec,precision_wilson95_lower=pl,recall=r,recall_lower=lo,
             natural_fpr=fn,masked_fpr=fm,natural_fpr_upper=nu,masked_fpr_upper=mu,
             projected_ppv05=ppv(r,wa,fpr,.05),projected_ppv20=ppv(r,wa,fpr,.20),projected_ppv05_lower_diagnostic=bound,
             screen_strict_dev=strict,independent=False))
    log('I4B_POLICY_GRID',u,role,len(out),'strict',sum(r['screen_strict_dev'] for r in out))
    return out

def report_policies(a,rs):
    tsv(a.output/'politicas_blocagem.tsv',rs)
    keys=('min_routes','max_pool','max_rarity','min_margin','max_birth_gap')
    audit={(r['uf'],tuple(r[k] for k in keys)):r for r in rs if r['role']=='CAL'}
    selected=[]
    for u in ('GO','SP'):
        gate=[r for r in rs if r['role']=='GATE' and r['uf']==u and r['accepted']>0]
        if not gate:continue
        strict=[r for r in gate if r['screen_strict_dev']]
        if strict:
            cand=sorted(strict,key=lambda r:(r['recall'] or 0,r['projected_ppv05_lower_diagnostic'] or 0),reverse=True)[:3]
            mode='STRICT_DEV_ONLY'
        else:
            # Diagnostic baseline, not an acceptance policy.
            cand=sorted(gate,key=lambda r:(r['projected_ppv05_lower_diagnostic'] or -1,r['recall'] or 0,r['accepted']),reverse=True)[:3]
            mode='NO_STRICT_DEV_POLICY'
        for i,r in enumerate(cand,1):
            cal=audit.get((u,tuple(r[k] for k in keys)))
            selected.append(dict(selection=mode,rank=i,**r))
            if cal:selected.append(dict(selection=mode,rank=i,**cal))
    tsv(a.output/'politicas_blocagem_gate_cal.tsv',selected)

def ablate(db,a,folder,u,role):
    p=folder/'anchor.parquet';t=folder/'target.parquet';cfg=rd(folder/'params.json')
    run(db,f"CREATE OR REPLACE TEMP TABLE chosen AS SELECT * FROM {pq([t])} WHERE role={q(role)}")
    run(db,f"""CREATE OR REPLACE TEMP TABLE historical AS SELECT DISTINCT ref FROM {pq([p])}""")
    run(db,f"""CREATE OR REPLACE TEMP TABLE anc AS SELECT * FROM {pq([p])}
        WHERE NOT (ref IN (SELECT ref FROM chosen) AND hash('v3_open:'||ref)%5=0)""")
    run(db,"CREATE OR REPLACE TEMP TABLE known_refs AS SELECT DISTINCT ref FROM anc")
    run(db,"""CREATE OR REPLACE TEMP TABLE tar AS SELECT e.*,k.ref IS NOT NULL known,
      CASE WHEN k.ref IS NOT NULL THEN 'KNOWN' WHEN h.ref IS NOT NULL THEN 'MASKED' ELSE 'NATURAL' END reason
      FROM chosen e LEFT JOIN known_refs k USING(ref) LEFT JOIN historical h USING(ref)""")
    run(db,"CREATE OR REPLACE TEMP TABLE tk AS "+key_sql('tar','eid',True))
    run(db,"CREATE OR REPLACE TEMP TABLE ak AS SELECT * FROM ("+key_sql('anc','ref',False)+") WHERE chave IN (SELECT chave FROM tk)")
    b="('MC','MD','CD','CM','FR')"
    run(db,f"""CREATE OR REPLACE TEMP TABLE kfreq AS SELECT chave,count(*)::BIGINT nf FROM ak GROUP BY chave
        HAVING count(*)<=CASE WHEN any_value(rota) IN {b} THEN {cfg['broad_freq']} ELSE {cfg['strong_freq']} END""")
    run(db,"""CREATE OR REPLACE TEMP TABLE matched AS SELECT t.id eid,k.id ref,t.rota,count(DISTINCT t.chave)::INTEGER keys,min(f.nf)::BIGINT rarity
        FROM tk t JOIN kfreq f USING(chave) JOIN ak k USING(chave) GROUP BY ALL""")
    run(db,"""CREATE OR REPLACE TEMP TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi FROM anc
        WHERE ref IN (SELECT ref FROM matched) GROUP BY ref""")
    run(db,"""CREATE OR REPLACE TEMP TABLE hits AS SELECT r.*,greatest(b.blo-t.bhi,t.blo-b.bhi,0) bg
         FROM matched r JOIN bounds b USING(ref) JOIN tar t USING(eid)
         WHERE greatest(b.blo-t.bhi,t.blo-b.bhi,0)<=6""")
    sample=query(db,"SELECT reason,count(*)::BIGINT groups FROM tar GROUP BY reason")
    frozen=query(db,"SELECT count(*)::BIGINT episodes,count(DISTINCT ref)::BIGINT anchors FROM anc")[0]
    unique={x['rota']:x['unique_known'] for x in query(db,"""WITH a AS (SELECT h.eid,h.ref,min(rota) rota,count(*) n FROM hits h JOIN tar t USING(eid) WHERE t.known AND h.ref=t.ref GROUP BY 1,2)
                  SELECT rota,count(*)::BIGINT unique_known FROM a WHERE n=1 GROUP BY rota""")}
    cases=[('ALL13',ROUTES),('V2_5',ROUTES[:5]),('V3_8_ADDED',ROUTES[5:])]+[(r,(r,)) for r in ROUTES]+[('WITHOUT_'+r,tuple(x for x in ROUTES if x!=r)) for r in ROUTES]
    allrows=[];policies=[]
    for case,subset in cases:
        guard(a);tt=time.monotonic()
        out=route_case(db,subset,case,'COMMON_RANK',cfg['k']);dt=round(time.monotonic()-tt,3)
        for z in out:allrows.append(dict(uf=u,role=role,**z,unique_known_uncapped=unique.get(case,0) if case in ROUTES else None,seconds=dt))
        log('I4_ROUTE',u,role,case,dt)
        if case=='ALL13':policies=screen_policies(db,u,role)
    tt=time.monotonic()
    for z in route_case(db,ROUTES,'ALL13','V3_ORIGINAL_TIER',cfg['k']):allrows.append(dict(uf=u,role=role,**z,unique_known_uncapped=None,seconds=round(time.monotonic()-tt,3)))
    return allrows,[dict(uf=u,role=role,**x,**frozen) for x in sample],policies
def report_routes(a):
    rs=[];sm=[];policies=[]
    for p in sorted((a.output/'private/route_result').glob('*/*/done.json')):
        rs+=rd(p.parent/'metrics.json');sm+=rd(p.parent/'sample.json');policies+=rd(p.parent/'policies.json')
    tsv(a.output/'rotas.tsv',rs);tsv(a.output/'amostragem_rotas.tsv',sm)
    lookup={(r['uf'],r['role'],r['k'],r['case']):r for r in rs if r['ranking']=='COMMON_RANK' and r['reason']=='KNOWN'}
    rows=[]
    for (u,z,k,case),r in lookup.items():
        if case not in ROUTES:continue
        allr=lookup.get((u,z,k,'ALL13'));wo=lookup.get((u,z,k,'WITHOUT_'+case))
        if allr and wo:
            rows.append(dict(uf=u,role=z,k=k,rota=case,known=r['groups'],isolado_hits=r['hit_at_k'],union_hits=allr['hit_at_k'],sem_rota_hits=wo['hit_at_k'],
                delta_retirada_hits=allr['hit_at_k']-wo['hit_at_k'],delta_retirada_pp=100*(allr['hit_at_k']-wo['hit_at_k'])/r['groups'],unique_known_uncapped=r['unique_known_uncapped']))
    tsv(a.output/'rotas_marginais.tsv',rows)
    report_policies(a,policies)
def prepare_routes(a):
    # This branch is independent of the billion-row census.
    root,months,inv=inputs(a)
    db=con(a)
    try:
        # Run the exact real month that failed V5I; retain the validated
        # checkpoint for the recent census. No data copied to the chat/Git.
        dev_selection(a,db)
        k=('AC','202601')
        if k not in months:k=min(months)
        complete(a,'PRECHECK_MONTH',active='_'.join(k))
        z=month_job(a,db,root,*k,months[k],a.output/'private/month'/k[0]/k[1],'devrefs')
        log('PRECHECK_MONTH_OK',*k,sum(r['registros'] for r in z['counts']))
        route_prepare(a,db);complete(a,'I4_INPUT_COMPLETE')
    finally:db.close()
def routes(a):
    raw=ssh_text(f'cat {REMOTE}/I4_INPUT_DONE.json');z=json.loads(raw)
    need(z['code']==h(__file__) and z['parent_run']==a.parent_run,'I4 input provenance')
    db=con(a);n=0
    try:
      for u in ('GO','SP'):
        folder=pull_bundle(a,u,'route')
        for role in ('GATE','CAL'):
            guard(a);out=private(a.output/'private/route_result'/u/role);mk=out/'done.json'
            fp=digest([h(__file__),h(folder/'ready.json'),role])
            if not reuse(mk,fp):
                complete(a,'I4_ROUTES',active=u+'_'+role,route_units_done=n,route_units_planned=4)
                rs,sm,policies=ablate(db,a,folder,u,role)
                atomic(out/'metrics.json',rs);atomic(out/'sample.json',sm);atomic(out/'policies.json',policies);finish_mark(mk,fp,[out/'metrics.json',out/'sample.json',out/'policies.json'])
            n+=1;report_routes(a)
      atomic(a.output/'I4_DONE.json',dict(code=h(__file__),parent_run=a.parent_run,units=4))
      complete(a,'I4_COMPLETE',route_units_done=4,route_units_planned=4)
    finally:report_routes(a);db.close()
# ----- deliverables, tests and entry points -----
def summary_counts(a,counts):
    agg={}
    for r in counts:
        k=(r['uf'],r['comp'][:4],r['sub'],r['pcdt'],r['procgrp'])
        if k not in agg:agg[k]=dict(uf=k[0],ano=k[1],sub=k[2],pcdt=k[3],procgrp=k[4],registros=0,
             cnspcn_ausentes=None if k[2]=='PA' else 0,outros_formatos=None if k[2]=='PA' else 0,
             chaves_avaliadas=0,conflitos=0,divergencia_comp=0,**{x+'_'+z:0 for x in ('base','exp') for z in CLASSES})
        v=agg[k];n=r['registros'];v['registros']+=n
        v['base_'+r['classe_base']]+=n;v['exp_'+r['classe_experimental']]+=n
        for x in ('cnspcn_ausentes','outros_formatos','chaves_avaliadas','conflitos','divergencia_comp'):
            if v[x] is not None:v[x]+=r[x]
    for r in agg.values():
        n=r['registros']
        need(sum(r['base_'+c] for c in CLASSES)==sum(r['exp_'+c] for c in CLASSES)==n,'class rollup conservation')
        for x in ('base','exp'):
            for z in CLASSES:r['pct_'+x+'_'+z]=100*r[x+'_'+z]/n if n else None
        r['pct_cnspcn_ausentes']=100*r['cnspcn_ausentes']/n if n and r['cnspcn_ausentes'] is not None else None
        r['pct_conflito_chave']=100*r['conflitos']/r['chaves_avaliadas'] if r['chaves_avaliadas'] else None
    tsv(a.output/'resumo_uf_pcdt_ano.tsv',[agg[k] for k in sorted(agg)])
def boxes(a,dists):
    # Actual empirical quartiles; whiskers are min/max, not Tukey fences.
    rs=[{k:r[k] for k in ('uf','ano','sub','pcdt','procgrp','lane','classe','pids','registros',
         *[n+'_'+m for n in ('n','n_month','n_auth','n_proc','n_cid','span_month','n_res','n_att','n_cnes') for m in ('min','q1','median','q3','max','mean','sd')])}
        for r in dists if r['ano']>='2024' and r['pcdt']!='OUTRO']
    html="""<!doctype html><html lang="pt-BR"><meta charset="utf-8"><title>ERLEN_PID — V5I</title>
<style>body{font:15px system-ui;margin:2rem;max-width:1100px;color:#182b38}h1{font-size:1.7rem}label{display:inline-block;margin:0 1rem 1rem 0}select{padding:.4rem;border:1px solid #9bb0bd;border-radius:4px}svg{width:100%;height:auto;border:1px solid #cad9e0;background:white}table{border-collapse:collapse;width:100%;margin-top:1rem}td,th{padding:.5rem;border-bottom:1px solid #cbd7e0;text-align:right}td:first-child,th:first-child{text-align:left}small{color:#536875}</style>
<h1>V5I — distribuições por PID e coorte</h1><p>2024–2026, competências disponíveis. Boxplots empíricos por PID-ano. As classes administrativas e experimentais não são equivalentes a pessoas comprovadas.</p>
<div id="filters"></div><div id="chart"></div><small>Caixa: Q1–Q3. Linha: mediana. Hastes: mínimo e máximo (não são cercas de Tukey). Escala log(1+x) opcional.</small><div id="tab"></div>
<script>const DATA=__DATA__;const fields=['uf','ano','sub','procgrp','pcdt','lane'];let f=document.getElementById('filters');
for(const k of fields){let l=document.createElement('label');l.textContent=k+' ';let s=document.createElement('select');s.id=k;l.append(s);f.append(l);s.onchange=()=>{updateOptions(k);draw()}}
let met=document.createElement('select');met.id='metric';for(const [v,t] of Object.entries({n:'Registros',n_month:'Competências',n_auth:'Autorizações',n_proc:'Procedimentos',n_cid:'Diagnósticos',span_month:'Duração (meses)',n_res:'Municípios residência',n_att:'Municípios atendimento',n_cnes:'CNES'})){let o=document.createElement('option');o.value=v;o.text=t;met.append(o)}f.append(met);met.onchange=draw;let ck=document.createElement('input');ck.type='checkbox';ck.checked=true;ck.onchange=draw;let lab=document.createElement('label');lab.append(ck,' log(1+x)');f.append(lab);
function updateOptions(changed){let prev=[];for(const k of fields){let s=document.getElementById(k);let old=s.value;let rows=DATA.filter(r=>prev.every(p=>r[p]===document.getElementById(p).value));let vals=[...new Set(rows.map(r=>r[k]))].sort();s.replaceChildren();for(const v of vals){let o=document.createElement('option');o.value=v;o.text=v;s.append(o)}if(vals.includes(old))s.value=old;else if(k==='uf'&&vals.includes('SP'))s.value='SP';else if(k==='ano'&&vals.includes('2026'))s.value='2026';else if(k==='lane'&&vals.includes('EXP'))s.value='EXP';prev.push(k)}}function esc(x){return String(x).replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]))}
function draw(){let rr=DATA.filter(r=>fields.every(k=>r[k]===document.getElementById(k).value));let m=met.value;let chart=document.getElementById('chart'),tab=document.getElementById('tab');if(!rr.length){chart.textContent='Sem registros neste recorte.';tab.innerHTML='';return}let tx=x=>ck.checked?Math.log1p(x):x;let max=Math.max(1,...rr.map(r=>tx(+r[m+'_max'])));let X=x=>160+tx(+x)/max*750;let H=rr.length*64+55;let svg='<svg viewBox="0 0 970 '+H+'">';let table='<table><thead><tr><th>Classe</th><th>PIDs</th><th>Registros</th><th>Média</th><th>DP</th><th>Q1</th><th>Mediana</th><th>Q3</th></tr></thead><tbody>';rr.forEach((r,i)=>{let y=32+i*64;let mi=X(r[m+'_min']),a=X(r[m+'_q1']),b=X(r[m+'_median']),c=X(r[m+'_q3']),ma=X(r[m+'_max']);svg+='<text x="12" y="'+(y+5)+'" font-size="13">'+esc(r.classe)+'</text><line x1="'+mi+'" x2="'+ma+'" y1="'+y+'" y2="'+y+'" stroke="#527183"/><path d="M'+mi+' '+(y-8)+'v16 M'+ma+' '+(y-8)+'v16" stroke="#527183"/><rect x="'+a+'" y="'+(y-14)+'" width="'+Math.max(1,c-a)+'" height="28" fill="#b3d9db" stroke="#347986"/><line x1="'+b+'" x2="'+b+'" y1="'+(y-14)+'" y2="'+(y+14)+'" stroke="#172f3d" stroke-width="2"/><text x="'+b+'" y="'+(y+30)+'" font-size="11" text-anchor="middle">'+esc(r[m+'_median'])+'</text>';let fmt=x=>x===''?'—':Number(x).toLocaleString('pt-BR',{maximumFractionDigits:2});table+='<tr><td>'+esc(r.classe)+'</td>'+[r.pids,r.registros,r[m+'_mean'],r[m+'_sd'],r[m+'_q1'],r[m+'_median'],r[m+'_q3']].map(x=>'<td>'+fmt(x)+'</td>').join('')+'</tr>'});chart.innerHTML=svg+'</svg>';tab.innerHTML=table+'</tbody></table>'}updateOptions('');draw();</script></html>"""
    html=html.replace('__DATA__',json.dumps(rs,ensure_ascii=False,separators=(',',':')).replace('<','\\u003c'))
    p=a.output/'boxplots_pcdt.html';t=p.with_suffix('.tmp');t.write_text(html,encoding='utf-8');os.replace(t,p)
def pack(a):
    names=('status.json','manifest.json','I1_DONE.json','I1_RECENT_DONE.json','I2_RECENT_DONE.json','I2_DONE.json','I3_DONE.json','I4_INPUT_DONE.json','I4_DONE.json',
      'classes_mensais.tsv','classes_ano.tsv','resumo_uf_pcdt_ano.tsv','distribuicoes.tsv','boxplots_pcdt.html',
      'referencia_pcdt.tsv','referencia_nacional.tsv','referencia_pcdt_recente.tsv','referencia_nacional_recente.tsv','triagem_coortes_recente.tsv','triagem_coortes.tsv','triagem_recente_erro.json','triagem_erro.json','adjacencias_mensal.tsv','adjacencias_ano.tsv','rotas.tsv','rotas_marginais.tsv','amostragem_rotas.tsv','politicas_blocagem.tsv','politicas_blocagem_gate_cal.tsv','contrato_v5i.json','inventory.json')
    fs=[a.output/n for n in names if (a.output/n).is_file()];need(fs,'no reports')
    p=a.archive;p.parent.mkdir(parents=True,exist_ok=True,mode=0o700);tmp=p.with_suffix('.tmp')
    def write(paths):
        with tarfile.open(tmp,'w:gz') as ar:
            for x in paths:need(x.is_file() and not x.is_symlink(),'report path');ar.add(x,arcname=x.name,recursive=False)
    write(fs)
    if tmp.stat().st_size>10*1024**2:
        keep=[]
        for x in fs:
            if x.suffix=='.tsv' and x.stat().st_size>400_000 and x.name not in ('rotas.tsv','rotas_marginais.tsv','amostragem_rotas.tsv','referencia_nacional.tsv','referencia_nacional_recente.tsv','politicas_blocagem.tsv','politicas_blocagem_gate_cal.tsv'):
                with x.open() as fp:
                    r=csv.DictReader(fp,delimiter='\t');rows=[z for z in r if z.get('ano',z.get('comp','')[:4])>='2024']
                    p2=a.output/('recente_'+x.name);tsv(p2,rows,r.fieldnames);keep.append(p2)
            else:keep.append(x)
        p2=a.output/'exportacao.json';atomic(p2,dict(scope='RECENT_DETAIL_WHEN_LARGE',full_reports_local=True,private_data_in_archive=False));keep.append(p2);write(keep)
        if tmp.stat().st_size>10*1024**2:
            omitted=[]
            for x in sorted(keep,key=lambda z:z.stat().st_size,reverse=True):
                if tmp.stat().st_size<=10*1024**2:break
                if x.name in ('status.json','manifest.json','contrato_v5i.json','exportacao.json') or x.name.endswith('_DONE.json'):continue
                keep.remove(x);omitted.append(x.name)
                atomic(p2,dict(scope='RECENT_DETAIL_WHEN_LARGE',omitted_from_archive=omitted,full_reports_local=True,private_data_in_archive=False));write(keep)
    os.replace(tmp,p);log('V5I_PACK',p,p.stat().st_size)
def contract(a):
    atomic(a.output/'contrato_v5i.json',dict(version='V5I',production_assignments=0,production_ready=False,test_consumed=False,
      I1='All available G/H disjoint ledger rows, exact cross-class counts; annual EXP and REF_ORIGINAL PID distributions. Classes reflect cohort composition; with U a PID is an isolated record. PA CNSPCN missingness undefined.',
      I2='Optional cohort coverage triage flags original consistent records >=80% for priority CQ, NOT probability; C/PA pending. RECENT lane 2023-26 first, separate marker and report; national historical stage subsequently. Original tokens only in APAC; national grouping across all source UFs; QC flags (not proof or probabilities); annual and retrospective windows 2008-26,2015-26,2015-24; balanced sex 40-60% with >=2 each, age interval tolerance 1mo, short or low evidence separate; Ferré 2025 flags OR. No geographic distance calculation: simultaneous residences and moves are proxies. No PA+APAC duplicate count in reference.',
      I3='2024-26 all available UFs. C0 exact, C1 +/-1, C2 +/-2, CV +/-2 and actual validity overlap with maximum three calendar-month differences; complete APAC source windows, unique original token, no invalid raw or sex/age conflicts. AS_OF excludes future source/movement. Unresolved administrative candidates, no ledger change. DEV concordance only on unanimous original key-months, entire target key masked. Groups are key/cohort/profile strata, correlated, not people or independent validation.',
      I4='GO/SP GATE/CAL V3 exposed DEV, historical 2019-21, targets 2023H2, one episode per reference, max 15000 per role, fixed anchor and sample, heldout ID exclusion, V4G reserve hash exclusion. All routes same compatibility, frequency and K; native V3 tier replay additionally. I4B predeclared 2268 route/ambiguity abstention policies per UF-role; GATE selection and CAL audit, Wilson diagnostic conditional on prevalence, no independence or production claims. No new ML.',
      exclusions='BI and other PA procedures outside G/H scope not read; distance/region and clinical expected treatment cadence deferred to V5J; CQ not tuned to holdout. Distinct authorizations use UF gestor and authorization. Full individuals never exported in archive.'))
def selftest(a):
    a.fixture=True
    db=con(a)
    try:
      # Fixture represents a real ledger joined to native file-row ordinals.
      root=private(a.output/'fixture');raw=root/'am.parquet';ledger=root/'ledger.parquet'
      copy(db,raw,"""SELECT * FROM (VALUES
       ('11','202401','202401','350001','0604000001','E10','I10','M','40','40','355030','355030','123','20240101','20240331'),
       ('11','202401','202401','350001','0604000001','E10','I10','M','40','40','355030','355030','123','20240101','20240331')
       ) t(ap_autoriz,ap_cmp,ap_mvm,ap_gestao,ap_pripal,ap_cidpri,ap_cidsec,ap_sexo,ap_coidade,ap_idade,ap_munpcn,ap_ufmun,ap_coduni,ap_dtinic,ap_dtfim)""")
      copy(db,ledger,"""SELECT * FROM (VALUES ('SP','202401','AM','am.parquet',0::BIGINT,'row0','029_DM1','0604','R_a','ORIGINAL','R_a','ORIGINAL','ADMIN',true,false,false,false,NULL::DOUBLE,NULL::DOUBLE),
        ('SP','202401','AM','am.parquet',1::BIGINT,'row1','029_DM1','0604','S_x','S','R_a','M','CAND',true,false,true,false,NULL::DOUBLE,NULL::DOUBLE))
        t(uf,competencia,sub,source_file,source_row,row_id,pcdt,procgrp,pid_base,classe_base,pid_experimental,classe_experimental,status_exp,chave_avaliada,conflito_chave,cnspcn_ausente,formato_outro,q_vpp_dev05,q_vpp_dev20)""")
      n=obs_table(db,root,'SP','202401','AM',dict(files=[st(raw)],path=str(ledger)));need(n==2,'selftest native')
      # Regressão do erro BinderException no primeiro mês. Exercita a função
      # real inteira, inclusive os CASE agregados, destino e retomada.
      rawpa=root/'pa.parquet'
      copy(db,rawpa,"SELECT '11' pa_autoriz,'202401' pa_cmp,'202401' pa_mvm,'350001' pa_gestao,'0604000001' pa_proc_id,'E10' pa_cidpri,'I10' pa_cidsec,'M' pa_sexo,'40' pa_idade,'355030' pa_munpcn,'355030' pa_ufmun,'123' pa_coduni,'P' pa_docorig")
      ledpa=root/'ledpa.parquet'
      copy(db,ledpa,f"SELECT * REPLACE ('PA' AS sub,'pa.parquet' AS source_file, 'pa0' AS row_id,'U_z' AS pid_base,'U' AS classe_base,'U_z' AS pid_experimental,'U' AS classe_experimental) FROM {pq([ledger])} WHERE source_row=0")
      mm=root/'parent.json';atomic(mm,dict(fixture=True))
      run(db,"CREATE TEMP TABLE devrefs AS SELECT 'a' ref")
      names={'AM':dict(files=[st(raw)],path=str(ledger),marker=str(mm),marker_sha=h(mm)),
             'PA0604':dict(files=[st(rawpa)],path=str(ledpa),marker=str(mm),marker_sha=h(mm))}
      mdir=root/'month'
      z=month_job(a,db,root,'SP','202401',names,mdir,'devrefs')
      need(sum(r['registros'] for r in z['counts'])==3,'selftest monthly total')
      need(sum(r['cnspcn_ausentes'] or 0 for r in z['counts'])==1 and all(r['cnspcn_ausentes'] is None for r in z['counts'] if r['sub']=='PA'),'selftest missing PA/AM')
      need(len(z['adj'])==3 and month_job(a,db,root,'SP','202401',names,mdir,'devrefs')==z,'selftest monthly restart/sidecars')
      # Exact per-year and report calculations on the same two sources.
      summary_counts(a,z['counts'])
      run(db,f"CREATE OR REPLACE TEMP TABLE annual AS SELECT lane,uf,sub,pcdt,procgrp,pid,{summed()} FROM {pq(z['profiles'])} GROUP BY ALL")
      need(db.execute("SELECT sum(n) FILTER(WHERE lane='EXP'),sum(n) FILTER(WHERE lane='REF_ORIGINAL') FROM annual").fetchone()==(3,1),'selftest annual conservation')
      n=obs_table(db,root,'SP','202401','AM',names['AM'])
      p=root/'p.parquet';profile(db,p)
      run(db,f"CREATE OR REPLACE TEMP TABLE annual AS SELECT lane,uf,sub,pcdt,procgrp,pid,{summed()} FROM {pq([p])} GROUP BY ALL")
      r=query(db,metrics_sql('annual'));need(len(r)==2 and any(x['classe']=='ADMIN_M' and x['n_auth']==1 and x['n']==2 for x in r),'selftest class')
      ds=query(db,dist_sql('('+metrics_sql('annual')+')'));need(len(ds)==2,'selftest distributions')
      ref=root/'ref.parquet';coh=root/'cohort.parquet'
      copy(db,ref,f"SELECT pid,'SP' uf,'2024' ano,hash(pid)%{BUCKETS} bucket,{summed()} FROM annual WHERE lane='REF_ORIGINAL' GROUP BY pid")
      copy(db,coh,"SELECT pid,uf,'2024' ano,sub,pcdt,procgrp,hash(pid)%32 bucket,n FROM annual WHERE lane='REF_ORIGINAL'")
      qc_profile(db,private(root/'qc'),0,[ref],[coh],a,'test')
      need(rd(root/'qc/national.json')[0]['pids']==1,'selftest national')
      ib=private(root/'year_input');shutil.copyfile(ref,ib/'ref.parquet');shutil.copyfile(coh,ib/'cohort.parquet')
      # Test per-year partitioning, avoiding inconsistent buckets in the fixture.
      copy(db,ib/'cohort.parquet',f"SELECT * REPLACE (hash(pid)%{BUCKETS} AS bucket) FROM {pq([coh])}")
      atomic(ib/'ready.json',dict(test=True))
      yt=shard_input_year(a,db,'2024',{'SP_2024':ib})
      need(shard_input_year(a,db,'2024',{'SP_2024':ib})==yt and len(list(yt.rglob('*.parquet')))==2,'selftest year shard reuse')
      old=a.mode;a.mode='iq-recent'
      try:qc_profile(db,private(root/'qc_recent'),0,[ref],[coh],a,'test-recent')
      finally:a.mode=old
      need(any(r['escopo']=='RECENTE_2023_2026' for r in rd(root/'qc_recent/national.json')),'selftest recent scope')
      run(db,"""CREATE OR REPLACE TEMP TABLE t0 AS SELECT * FROM (VALUES
       ('a','202401','AM','029_DM1','0604',1,100,110,'R_a','MASKED_DEV_KEY_MONTH',1::BIGINT),
       ('b','202401','PA','029_DM1','0604',1,100,110,NULL,'UNRESOLVED',1::BIGINT),
       ('c','202401','PA','029_DM1','0604',1,100,110,NULL,'UNRESOLVED',1::BIGINT))
       t(authid,comp,sub,pcdt,procgrp,sx,blo,bhi,truth,regime,n)""")
      run(db,"""CREATE OR REPLACE TEMP TABLE e0 AS SELECT * FROM (VALUES
       ('a','202401','AM','0604','R_a',false,1,100,110,DATE '2024-01-01',DATE '2024-03-31','202401',1::BIGINT),
       ('a','202402','AM','0604','R_a',false,1,100,110,DATE '2024-01-01',DATE '2024-03-31','202402',1::BIGINT),
       ('b','202312','AM','0604','R_b',false,1,100,110,DATE '2023-12-01',DATE '2024-02-29','202312',1::BIGINT),
       ('c','202312','AM','0604','R_c',false,1,100,110,DATE '2023-12-01',DATE '2024-02-29','202312',1::BIGINT),
       ('c','202402','AQ','0304','R_d',false,1,100,110,DATE '2024-01-01',DATE '2024-03-31','202402',1::BIGINT))
       t(authid,comp,sub,procgrp,ref,invalid,sx,blo,bhi,dt0,dt1,mvm,n)""")
      rs=adjacent_metrics(db,'t0','e0','202401','SP',{x:SUBS for x in ('202311','202312','202401','202402','202403')})
      m={(r['modo'],r['rota'],r['regime']):r for r in rs}
      need(m['RETRO','CV','MASKED_DEV_KEY_MONTH']['grupos_concordantes']==1,'selftest mask')
      need(m['AS_OF','CV','MASKED_DEV_KEY_MONTH']['grupos_aceitos']==0,'selftest future')
      need(m['RETRO','CV','UNRESOLVED']['grupos_aceitos']==1 and m['RETRO','CV','UNRESOLVED']['veto_token']==1,'selftest conflict')
      # Same candidate pool, all 13 key types. Synthetic episode shape.
      folder=private(root/'route');cols="""'R_a' ref,1 sx,100 blo,110 bhi,'m' first_mun,'m' last_mun,'c' first_cnes,'c' last_cnes,['med'] meds,['cid'] cids,['reg'] regimens,['dose'] dose_patterns,['flow'] flows"""
      # Ensure known target not assigned to the deterministic mask.
      refid=next('R_'+str(i) for i in range(100) if db.execute('select hash(?)%5<>0',['v3_open:R_'+str(i)]).fetchone()[0])
      copy(db,folder/'anchor.parquet','SELECT '+cols.replace('R_a',refid)+" UNION ALL SELECT "+cols.replace('R_a','R_b'))
      copy(db,folder/'target.parquet',"SELECT 'GATE' role,'E' eid,"+cols.replace('R_a',refid))
      atomic(folder/'params.json',dict(broad_freq=128,strong_freq=128,k=[96]))
      rs,sm,pp=ablate(db,a,folder,'SP','GATE')
      need(len(pp)==2268 and any(x['correct']==1 for x in pp) and not any(x['screen_strict_dev'] for x in pp),'selftest policy grid/no false assurance')
      report_policies(a,pp)
      need(len([r for r in rs if r['case']=='ALL13' and r['reason']=='KNOWN' and r['hit_at_k']==1])==2,'selftest ablation')
      need(all(any(r['case']==x and r['hit_at_k']==1 for r in rs) for x in ROUTES),'selftest routes')
      # Exercise full route preparation (real file names, manifests and
      # role-specific SQL), not merely the ablation on a prebuilt fixture.
      globals_v2,globals_v3=V2,V3
      v2=private(root/'v2');v3=private(root/'v3')
      ids=[str(i).zfill(64) for i in range(1,15) if db.execute("SELECT hash('v4g_person_20261222:'||?)%100<90",[str(i).zfill(64)]).fetchone()[0]][:4]
      need(len(ids)==4,'fixture IDs')
      for vv in (v2,v3):
          private(vv/'reports');atomic(vv/'reports/final.json',dict(status='FINALIZADO',aplicados=0))
      atomic(v2/'manifest.json',dict(digest='fixture'))
      atomic(v3/'manifest.json',dict(config=dict(broad_freq=128,strong_freq=128)))
      private(v3/'private/reserve')
      copy(db,v3/'private/reserve/heldout.parquet',"SELECT NULL::VARCHAR ref WHERE false")
      sample_sql=' UNION ALL '.join("SELECT "+q('E'+str(i))+" eid,"+cols.replace("'R_a'",q(ref)) for i,ref in enumerate(ids))
      copy(db,root/'ep_fixture.parquet',sample_sql)
      copy(db,root/'ep_empty.parquet','SELECT * FROM '+pq([root/'ep_fixture.parquet'])+' WHERE false')
      copy(db,root/'au_fixture.parquet','SELECT DISTINCT ref,true ok FROM '+pq([root/'ep_fixture.parquet']))
      copy(db,root/'au_empty.parquet','SELECT * FROM '+pq([root/'au_fixture.parquet'])+' WHERE false')
      def fake_shards(base,pattern,filename,n,src,empty):
          for j in range(n):
              dest=private(base/(pattern+f'_{j:02d}'))/filename
              shutil.copyfile(src if j==0 else empty,dest)
              atomic(dest.parent/'done.json',dict(digest='fixture',files={filename:dest.stat().st_size}))
      for idx,u in enumerate(('GO','SP')):
          for period in ('A_201901_202112','T_202307_202312'):
              fake_shards(v2/'private',f'ep_{period}_{u}','episodios.parquet',16,root/'ep_fixture.parquet',root/'ep_empty.parquet')
          for j,role in enumerate(('GATE','CAL')):
              p1=private(v3/'private'/f'sample_{role}_{u}')/'targets.parquet'
              copy(db,p1,f"SELECT eid,ref FROM {pq([root/'ep_fixture.parquet'])} WHERE ref={q(ids[2*idx+j])}")
      for period in ('A_201901_202112','T_202307_202312'):
          fake_shards(v2/'private',f'audit_{period}','auditoria.parquet',8,root/'au_fixture.parquet',root/'au_empty.parquet')
      globals()['V2']=v2;globals()['V3']=v3
      try:
          route_prepare(a,db)
          need((a.output/'I4_INPUT_DONE.json').is_file(),'selftest prepare done')
          for u in ('GO','SP'):
              need(db.execute('SELECT count(*) FROM '+pq([a.output/'routes/bundles'/u/'target.parquet'])).fetchone()[0]==2,'selftest prepared GATE/CAL')
          route_prepare(a,db)
          # Full source worker 2023–26, then old years, using exact checkpoint
          # paths and real report writers. Stub only remote location metadata.
          old_globals={k:globals()[k] for k in ('G','H','inputs')}
          root2=private(root/'history')
          rawn=root2/'am.parquet';ledn=root2/'ledger.parquet'
          copy(db,rawn,f"SELECT * REPLACE ('202201' AS ap_cmp,'202201' AS ap_mvm) FROM {pq([raw])}")
          copy(db,ledn,f"SELECT * REPLACE ('202201' AS competencia) FROM {pq([ledger])}")
          # Name the native file relative to common ROOT, as the ledgers do.
          copy(db,root2/'ledger.parquet',f"SELECT * REPLACE ('history/am.parquet' AS source_file) FROM {pq([ledn])}")
          hist={'AM':dict(files=[st(rawn)],path=str(ledn),marker=str(mm),marker_sha=h(mm))}
          units={('SP','202401'):names,('SP','202201'):hist}
          inv={('SP','202401'):{'AM':[st(raw)],'PA':[st(rawpa)]},('SP','202201'):{'AM':[st(rawn)]}}
          globals()['G']=private(root/'fake_G');globals()['H']=private(root/'fake_H')
          atomic(globals()['G']/'manifest.json',dict(test=True));atomic(globals()['H']/'manifest.json',dict(test=True))
          globals()['inputs']=lambda _a:(root,units,inv)
          aa=SimpleNamespace(**vars(a));aa.output=private(root/'source_endtoend');aa.progress={};aa.mode='recent'
          try:
              source(aa)
              need(rd(aa.output/'I1_RECENT_DONE.json')['units']==1,'selftest recent marker')
              adjacent(aa)
              need(rd(aa.output/'I3_DONE.json')['units']==1,'selftest adjacent worker')
              mtime=(aa.output/'ready/SP_2024.json').stat().st_mtime_ns
              aa.mode='source';source(aa)
              need(rd(aa.output/'I1_DONE.json')['units']==2 and (aa.output/'ready/SP_2024.json').stat().st_mtime_ns==mtime,'selftest real annual checkpoint reuse')
              with (aa.output/'classes_mensais.tsv').open() as fp:
                  rr=list(csv.DictReader(fp,delimiter='\t'))
              need(sum(int(r['registros']) for r in rr)==5,'selftest entire annual rollup')
              rows=rd(root/'qc_recent/cohort.json')
              tsv(root/'ref_fixture.tsv',rows)
              # Fixture history only 2022; recent triage sees 2024 records.
              cohort_summary(aa.output/'resumo_uf_pcdt_ano.tsv',root/'ref_fixture.tsv',root/'triage_fixture.tsv',True)
              need((root/'triage_fixture.tsv').is_file(),'selftest cohort coverage')
          finally:
              for k,val in old_globals.items():globals()[k]=val
      finally:globals()['V2']=globals_v2;globals()['V3']=globals_v3
      log('SELFTEST_OK V5I1: real AM/PA month path, full recent/history resume, national/recent QC, temporal veto, 13 routes, 2268 policies, route prep')
    finally:db.close()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('prepare','recent','source','iq','iq-recent','adjacent','routes','self-test','pack'))
    p.add_argument('--output',type=Path,required=True);p.add_argument('--archive',type=Path)
    p.add_argument('--run-id',default='fixture');p.add_argument('--parent-run',default='fixture')
    p.add_argument('--memory',default='12GB');p.add_argument('--threads',type=int,default=3);p.add_argument('--max-rss-gib',type=int,default=24);p.add_argument('--budget-min',type=int,default=900)
    a=p.parse_args();a.start=time.monotonic();a.progress=dict(parent_run=a.parent_run,production_ready=False)
    private(a.output)
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    if a.mode=='self-test':selftest(a);return
    expected='bureta' if a.mode in ('prepare','recent','source','adjacent') else 'pipeta'
    need(socket.gethostname().split('.')[0]==expected,'incorrect host')
    need(re.fullmatch(r'[0-9]{8}_[0-9]{6}',a.run_id) and re.fullmatch(r'[0-9]{8}_[0-9]{6}',a.parent_run),'invalid run')
    worker={'prepare':prepare_routes,'recent':source,'source':source,'iq':quality,'iq-recent':quality,'adjacent':adjacent,'routes':routes}[a.mode]
    contract(a)
    try:
        complete(a,'START');worker(a)
        status(a,'V5I_STAGE_COMPLETE')
    except (f.Stop,KeyboardInterrupt) as e:
        status(a,'V5I_BUDGET_STOP',stop_reason=str(e));raise SystemExit(75)
    except Exception as e:
        status(a,'V5I_FAILED',error_type=type(e).__name__);raise
if __name__=='__main__':main()
