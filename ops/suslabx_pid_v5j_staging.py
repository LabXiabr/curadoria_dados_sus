#!/usr/bin/env python3
"""V5J: versioned Parquet identity sidecar staging and read-only PostgreSQL
source reconciliation. No production activation, no writes in PostgreSQL.
All individual records stay on authorized machines. Python stdlib only.
"""
import argparse, csv, datetime, hashlib, io, json, os, re, shutil, subprocess, sys, tarfile, time
from pathlib import Path
from collections import defaultdict
os.umask(0o077)
G=Path('/var/tmp/erlen_v5g_bureta_ferre')
H=Path('/var/tmp/erlen_v5h_bureta_ferre')
PINS={'V5G':'ebd777f35ce113cc277cf1dfa62861313ce4023ad659e9b0165845fc59a099c7','V5H':'d240d5331114a5afa954d7d2d484c00ea146a4ecd209f54bee959901a8d0265f'}
RUNS={'V5G':'20261230_211045','V5H':'20261231_121004'}
UF=set('AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO'.split())
NAMES=('AM','AQ','AR','PA0604','PA0304')
SCHEMAS={s:'sia_200801__'+s.lower() for s in ('AM','AQ','AR','PA')}
MONITOR='https://dev.labx.ia.br/erlen-pid/'
I1=Path('/var/tmp/erlen_v5i1_bureta_ferre')
I2=Path('/var/tmp/erlen_v5i1_pipeta_ferre')
I_PIN='8f070a1c7ca8d75191882f1e426b15da5089a54b46947c58b79da23bea8408d1'
I_RUN='20261231_172708'
def need(ok,msg):
    if not ok: raise RuntimeError(msg)
def now():return datetime.datetime.now().astimezone().isoformat()
def outdir(p):
    p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(p.is_dir() and not p.is_symlink() and p.stat().st_uid==os.getuid() and not p.stat().st_mode&0o077, 'directory must be private: '+str(p))
    return p
def rd(p):return json.loads(Path(p).read_text())
def atomic(p,x):
    p=Path(p);p.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    t=p.with_name(p.name+'.tmp');t.write_text(json.dumps(x,ensure_ascii=False,sort_keys=True,indent=2)+'\n');os.replace(t,p)
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        for b in iter(lambda:f.read(4<<20),b''):h.update(b)
    return h.hexdigest()
def info(p):
    p=Path(p);s=p.stat();return [str(p),s.st_size,s.st_mtime_ns]
def verify(ds):
    for d in ds:need(info(d[0])==d,'changed artifact: '+str(d[0]))
def tsv(p,rs,fields):
    t=p.with_name(p.name+'.tmp')
    with t.open('w',newline='') as f:
        w=csv.DictWriter(f,fields,delimiter='\t',extrasaction='ignore');w.writeheader();w.writerows(rs)
    os.replace(t,p)
def status(a,name,**kw):
    atomic(a.output/(a.mode+'_status.json'),dict(status=name,run_id=a.run_id,updated=now(),algorithm='V5G+V5H PID; V5I.1 QC; staging V5J',base_edition=RUNS,validation='EXPERIMENTAL; INDEPENDENT TEST NOT CONSUMED',production_ready=False,production_assignments=0,test_consumed=False,monitor_url=MONITOR,**kw))
def checktime(a):return time.time()<a.deadline-120
def periods(x):return (-(int(x['comp'])),x['uf'],x['sub'])
def copy_verified(src,dest,expected):
    src=Path(src);dest=Path(dest);need(info(src)==expected,'source changed before copy')
    dest.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    tmp=dest.with_name(dest.name+'.incoming');digest=hashlib.sha256()
    with src.open('rb') as fi,tmp.open('wb') as fo:
        for block in iter(lambda:fi.read(4<<20),b''):
            digest.update(block);fo.write(block)
        fo.flush();os.fsync(fo.fileno())
    hx=digest.hexdigest()
    need(info(src)==expected and tmp.stat().st_size==expected[1] and sha(tmp)==hx,'copy verification')
    os.replace(tmp,dest);return hx
def plan(a,bases=None,expected_months=6048,expected_quality=27):
    fixture=bases is not None
    bases=bases or {'V5G':G,'V5H':H}
    gm=rd(bases['V5G']/'manifest.json');hm=rd(bases['V5H']/'manifest.json')
    need(hm['v5g']==sha(bases['V5G']/'manifest.json'),'G/H lineage')
    root=Path(gm['source']).resolve();need(str(root)==hm['source'] and root.is_dir(),'source root')
    for v,b in bases.items():
        z=rd(b/'status.json'); m=rd(b/'manifest.json')
        need(z['run_id']==RUNS[v] and z['status']==v+'_COMPLETE' and z['months_done']==z['months_planned']==expected_months,'incomplete '+v)
        need(m['code']==PINS[v],'wrong edition '+v)
    az=rd(bases['V5H']/'audit_status.json');need(az['status']=='AUDIT_COMPLETE' and az['completed']==az['planned']==expected_months,'audit missing')
    ledgers=[];source_map={};counts=defaultdict(lambda:defaultdict(lambda:[0,0]));seen=set()
    cohort=defaultdict(lambda:[0,0,0,0,0,0,0])
    for v,b in bases.items():
        marks=sorted((b/'private/month').glob('*/*/done.json'))
        need(len(marks)==expected_months,'missing markers '+v)
        for p in marks:
            z=rd(p);f=z['fp'];u,c=f['uf'],f['comp']
            need(u in UF and re.fullmatch(r'20\d{2}(0[1-9]|1[0-2])',c) and p.parent.parent.name==u and p.parent.name==c,'month grain')
            need(f['code']==PINS[v],'marker code')
            verify(z['files'])
            for s,ds in f['sources'].items():
                if not ds:continue
                verify(ds)
                key=(u,c,s)
                need(all(Path(x[0]).resolve().is_relative_to(root) for x in ds),'source outside snapshot')
                names=[str(Path(x[0]).relative_to(root)) for x in ds]
                need(key not in source_map or source_map[key]==names,'G/H source mismatch')
                source_map[key]=names
            for x in z['files']:
                name=Path(x[0]).stem
                if name not in NAMES:continue
                need((u,c,name) not in seen,'overlapping scope');seen.add((u,c,name))
                if v=='V5G':n=z['n_am'] if name=='AM' else z['n_pa']
                else:n=z['rows'][name]
                ledgers.append(dict(uf=u,comp=c,sub=name,version=v,rows=n,artifact=x,marker_sha=sha(p)))
            # Aggregates already calculated on the actual physical source.
            for r in z['counts']:
                s,pr=r['sub'],r['procgrp'];n=int(r['registros'])
                if (v=='V5G' and s not in ('AM','PA')) or (v=='V5H' and s=='AM'):continue
                if s=='PA' and (pr not in ('0604','0304') or (v=='V5G' and pr!='0604') or (v=='V5H' and c>='202501' and pr=='0604')):continue
                key=(u,c,s);v0=counts[key][pr]
                v0[0]+=n;v0[1]+=int(r.get('cnspcn_ausentes',0))
                k=(u,c,s,pr,r['pcdt'])
                w=cohort[k]
                for i,col in enumerate(('registros','originais','recuperaveis_c','candidatos_m','candidatos_g','episodios_s','isolados_u')):w[i]+=int(r.get(col,0))
    # Keep all physical sources, including available PA files with zero rows in scope.
    jobs=[dict(uf=u,comp=c,sub=s,files=files,expected=counts.get((u,c,s),{})) for (u,c,s),files in source_map.items()]
    # Distinguish no data source from a source with a zero count.
    sums=defaultdict(int)
    for r in ledgers:sums[r['uf'],r['comp'],'PA' if r['sub'].startswith('PA') else r['sub']]+=r['rows']
    need(all(sums[k]==sum(v[0] for v in counts.get(k,{}).values()) for k in source_map),'plan row conservation')
    need(sum(sums.values())==sum(x['rows'] for x in ledgers),'plan total')
    with (bases['V5H']/'auditoria_ledgers.tsv').open() as f:audit=list(csv.DictReader(f,delimiter='\t'))
    need(len(audit)==expected_months and all(r['status']=='OK' and int(r['invalid'])==int(r['overlap'])==0 for r in audit) and sum(int(r['rows']) for r in audit)==sum(sums.values()),'audit count mismatch')
    ledgers.sort(key=periods);jobs.sort(key=periods)
    if not fixture:
        i=rd(I1/'I1_DONE.json');im=rd(I1/'manifest.json')
        need(i==dict(code=I_PIN,parent_run=RUNS['V5H'],units=513),'I1 completion')
        need(im['code']==I_PIN and im['parent_G']==sha(bases['V5G']/'manifest.json') and im['parent_H']==sha(bases['V5H']/'manifest.json') and im['source']==str(root),'I1 lineage')
        with (I1/'resumo_uf_pcdt_ano.tsv').open() as f:
            need(sum(int(r['registros']) for r in csv.DictReader(f,delimiter='\t'))==sum(sums.values()),'I1 census total')
    # Quality stores are scope-specific; V5H integrated recent only, V5G older
    # AM/PA quality stays labeled as partial. Do not silently apply it to AQ/AR.
    quality=[]
    for v,b in bases.items():
        for m in sorted((b/'quality').glob('*/ready.json')):
            z=rd(m);p=m.parent/'clusters.parquet'
            need(z['version']==v and p.stat().st_size==z['bytes'],'quality lineage')
            quality.append(dict(version=v,key=m.parent.name,scope=z['scope'],artifact=info(p),sha256=z['sha256']))
    need(len([q for q in quality if q['version']=='V5H' and q['key'].endswith('_RECENT')])==expected_quality,'recent IQ missing')
    # Write private plan; PG plan is aggregate only, with table/file names.
    atomic(a.output/'contract.json',dict(version='V5J_STAGING',pid_algorithm='V5G+V5H',quality_algorithm='V5I.1',data_edition=RUNS,quality_edition=I_RUN,created_date='2027-01-01',physical_key=['source_file','source_row'],source_snapshot=str(root),default_identity='CASE WHEN classe_base IN (ORIGINAL,C) THEN pid_base ELSE NULL END; C remains conditional to audit',experimental_identity='pid_experimental and classe_experimental; never overwrite original',quality='V5I.1 APAC ORIGINAL only; annual keyed by pid+ano; historical keyed by pid+escopo. V5G/V5H IQ scope explicit; not probabilities',probabilities='not homologated; no new probability assignment',monitor_url=MONITOR,production_ready=False))
    manifest=dict(run_id=a.run_id,version='V5J',created=now(),source=str(root),parent=RUNS,quality_reference_run=I_RUN,quality_reference_pin=I_PIN,algorithm_pins=PINS,source_manifests={v:sha(b/'manifest.json') for v,b in bases.items()},rows=sum(sums.values()),ledgers=ledgers,quality=quality,production_ready=False,independent_test_required=True)
    if (a.output/'stage_plan.json').exists():
        old=rd(a.output/'stage_plan.json');manifest['created']=old['created'];need(old==manifest,'immutable plan changed')
    else:atomic(a.output/'stage_plan.json',manifest)
    pgplan=dict(run_id=a.run_id,scope='raw physical source, not SABEIS',parent=RUNS,plan_sha=sha(a.output/'stage_plan.json'),jobs=jobs)
    atomic(a.output/'pg_plan.json',pgplan)
    avail=[dict(uf=u,comp=f'{y}{m:02d}',sub=s,status='SOURCE_PRESENT' if (u,f'{y}{m:02d}',s) in source_map else 'NO_SOURCE') for u in sorted(UF) for y in range(2008,2027) for m in range(1,13) for s in SCHEMAS]
    tsv(a.output/'source_availability.tsv',avail,['uf','comp','sub','status'])
    fields=['uf','comp','sub','procgrp','pcdt','registros','originais','recuperaveis_c','candidatos_m','candidatos_g','episodios_s','isolados_u']
    tsv(a.output/'pcdt_mensal.tsv',[dict(zip(fields,(*k,*v))) for k,v in sorted(cohort.items())],fields)
    status(a,'PLAN_COMPLETE',ledger_files=len(ledgers),rows=manifest['rows'],pg_units=len(jobs),quality_files=len(quality))
    print('PLAN_COMPLETE',len(ledgers),manifest['rows'],len(jobs),flush=True)
def stage(a):
    m=rd(a.output/'stage_plan.json');need(m['run_id']==a.run_id,'wrong run')
    fs=m['ledgers'];qs=m['quality'];items=[];plan_sha=sha(a.output/'stage_plan.json')
    for r in fs:
        items.append((f"ledger/uf={r['uf']}/competencia={r['comp']}/{r['sub']}.parquet",r['artifact'],None,r['rows']))
    for r in sorted(qs,key=lambda x:(x['version']!='V5H',x['key'])):
        items.append((f"quality/{r['version']}/{r['key']}/clusters.parquet",r['artifact'],r['sha256'],0))
    # Recent quality first then recent ledger.
    items.sort(key=lambda v:(0 if v[0].startswith('quality/V5H/') else 1 if v[0].startswith('ledger/') and int(v[0].split('competencia=')[1][:4])>=2024 else 2 if v[0].startswith('quality/') else 3))
    markers=outdir(a.output/'checkpoints');n=rows=byte_count=0
    def report(s):
        status(a,s,completed=n,planned=len(items),rows_staged=rows,rows_planned=m['rows'],bytes_staged=byte_count,plan_sha=plan_sha)
        print(s,n,'/',len(items),'rows',rows,flush=True)
    for rel,artifact,expected,rc in items:
        if not checktime(a):report('STAGE_BUDGET_STOP');return 75
        # HDD storage only for staging, do not exhaust source NVMe.
        need(shutil.disk_usage(a.output).free>=max(150*10**9,artifact[1]*2),'staging disk reserve')
        dest=a.output/rel;key=hashlib.sha256(rel.encode()).hexdigest();marker=markers/(key+'.json')
        if marker.exists():
            z=rd(marker);need(z['src']==artifact and z['path']==rel and info(dest)==z['dst'],'checkpoint changed '+rel)
        else:
            hx=copy_verified(artifact[0],dest,artifact)
            if expected:need(hx==expected,'IQ checksum mismatch')
            atomic(marker,dict(src=artifact,dst=info(dest),sha256=hx,path=rel,rows=rc))
        n+=1;rows+=rc;byte_count+=artifact[1]
        if n%100==0:report('STAGE_RUNNING')
    need(rows==m['rows'],'stage total')
    report('STAGE_COMPLETE')
    atomic(a.output/'LEDGER_READY.json',dict(run_id=a.run_id,plan_sha=sha(a.output/'stage_plan.json'),rows=rows,files=n,ready_for_review=True,production_ready=False,validation_required=True))
    return 0
def ident(x):
    need(re.fullmatch(r'[a-z_][a-z0-9_]*',x) is not None,'unsafe SQL identifier');return '"'+x+'"'
def source_relation(path,sub,uf,comp):
    z=dict(x.split('=',1) for x in Path(path).parts[:-1] if '=' in x)
    need(z.get('uf','').upper()==uf and z.get('competencia')==comp,'source partition mismatch')
    need(z.get('source_service') in ('bureta','pipeta'),'source service not allowed')
    sch=z.get('source_schema','');tbl=z.get('source_table','')
    need(sch==SCHEMAS[sub] and bool(tbl),'unexpected physical schema')
    ident(sch);ident(tbl)
    return z['source_service'],sch,tbl
def pgsql(service,sql,timeout=80):
    need(service in ('bureta','pipeta'),'source service')
    env=dict(os.environ,PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=60000 -c lock_timeout=2000 -c max_parallel_workers_per_gather=0 -c application_name=erlen_pid_v5j_readonly',PGCONNECT_TIMEOUT='10')
    p=subprocess.run(['psql','-X','-w','--csv','-v','ON_ERROR_STOP=1','-d','service='+service,'-c',sql],env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=timeout)
    if p.returncode:raise RuntimeError('PostgreSQL SELECT unavailable or timed out: '+service)
    return list(csv.DictReader(io.StringIO(p.stdout)))
def pgquery(job,catalog,query=pgsql):
    s,u,c=job['sub'],job['uf'],job['comp']
    relations=[source_relation(f,s,u,c) for f in job['files']]
    need(len(set(relations))==len(relations),'nonunique table mapping')
    proc='pa_proc_id' if s=='PA' else 'ap_pripal';src=defaultdict(list)
    for svc,schema,t in relations:
        cols=catalog.get((svc,schema,t),set())
        need(proc in cols and (s=='PA' or 'ap_cnspcn' in cols),'missing exact table/columns or service')
        p='btrim('+ident(proc)+'::text)'
        expr=f"CASE WHEN {p} ~ '^[0-9]{{1,10}}$' THEN left(lpad({p},10,'0'),4) ELSE 'INVALIDO' END"
        absent='false' if s=='PA' else "(ap_cnspcn IS NULL OR btrim(ap_cnspcn::text)='' OR btrim(ap_cnspcn::text) ~ '^0+$')"
        where=f" WHERE ({expr}) IN ('0604','0304')" if s=='PA' else ''
        src[svc].append(f"SELECT {expr} procgrp,count(*) n,count(*) FILTER (WHERE {absent}) missing FROM {ident(schema)}.{ident(t)}{where} GROUP BY 1")
    need(src,'empty job');got=defaultdict(lambda:[0,0])
    for svc,sqls in src.items():
        rows=query(svc,"SELECT procgrp,sum(n)::bigint n,sum(missing)::bigint missing FROM ("+" UNION ALL ".join(sqls)+") q GROUP BY 1")
        for r in rows:
            v=got[r['procgrp']];v[0]+=int(r['n']);v[1]+=int(r['missing'])
    exp={k:v for k,v in job['expected'].items() if v[0]>0}
    return dict(got),exp
def pg_guard(a):
    while checktime(a):
        mem=int(re.search(r'^MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text(),re.M).group(1))*1024
        if mem>=8*2**30 and os.getloadavg()[0]<8:return True
        time.sleep(30)
    return False
def pg(a):
    p=rd(a.output/'pg_plan.json');need(p['run_id']==a.run_id,'wrong run')
    # Verify both original source services independently (no password output).
    catalog=defaultdict(set);dbs={};failed=[]
    for service in ('bureta','pipeta'):
        try:
            db=pgsql(service,"SELECT current_database() db,current_setting('transaction_read_only') ro")[0]
            need(db['ro']=='on','not read-only');dbs[service]=db['db']
            cols=pgsql(service,"SELECT table_schema,table_name,column_name FROM information_schema.columns WHERE table_schema IN ('sia_200801__pa','sia_200801__am','sia_200801__aq','sia_200801__ar') AND column_name IN ('pa_proc_id','ap_pripal','ap_cnspcn')")
            for r in cols:catalog[service,r['table_schema'],r['table_name']].add(r['column_name'])
        except Exception:failed.append(service)
    if len(failed)==2:
        status(a,'PG_UNAVAILABLE',services_failed=failed,completed=0,planned=len(p['jobs']));return 2
    md=outdir(a.output/'pg_checkpoints');n=0;rs=[]
    fields=['uf','comp','sub','status','expected_rows','pg_rows','expected_missing','pg_missing','detail']
    def report(s):
        tsv(a.output/'pg_reconciliacao.tsv',rs,fields)
        status(a,s,completed=n,planned=len(p['jobs']),databases=dbs,services_failed=failed,recent_planned=sum(j['comp']>='202501' for j in p['jobs']),recent_ok=sum(r['comp']>='202501' and r['status']=='OK' for r in rs),ok=sum(r['status']=='OK' for r in rs),divergent=sum(r['status']=='DIVERGENT' for r in rs),unverified=sum(r['status'] not in ('OK','DIVERGENT') for r in rs),plan_sha=p['plan_sha'])
        print(s,n,'/',len(p['jobs']),flush=True)
    for j in p['jobs']:
        if not pg_guard(a):report('PG_BUDGET_STOP');return 75
        fn=md/f"{j['uf']}_{j['comp']}_{j['sub']}.json"
        if fn.exists() and not (a.retry_unverified and rd(fn)['result']['status']=='NOT_VERIFIED'):
            old=rd(fn);need(old['plan_sha']==p['plan_sha'],'PG checkpoint mismatch');r=old['result']
        else:
            r=dict(uf=j['uf'],comp=j['comp'],sub=j['sub'],expected_rows=sum(v[0] for v in j['expected'].values()),expected_missing=sum(v[1] for v in j['expected'].values()))
            try:
                got,exp=pgquery(j,catalog);r.update(status='OK' if got==exp else 'DIVERGENT',pg_rows=sum(v[0] for v in got.values()),pg_missing=sum(v[1] for v in got.values()),detail=json.dumps(dict(expected=exp,actual=got),sort_keys=True))
            except (RuntimeError,subprocess.TimeoutExpired) as e:
                r.update(status='NOT_VERIFIED',detail=str(e))
            atomic(fn,dict(plan_sha=p['plan_sha'],result=r,checked_at=now()))
        n+=1;rs.append(r)
        if n%25==0:report('PG_RUNNING')
    report('PG_COMPLETE' if all(r['status']=='OK' for r in rs) else 'PG_REVIEW_REQUIRED')
    return 0
def qliteral(x):return "'"+str(x).replace("'","''")+"'"
def qc(a):
    # Run only on Pipeta, where V5I.1's validated QC shards already reside.
    import duckdb
    m=rd(I2/'I2_DONE.json');need(m==dict(code=I_PIN,parent_run=RUNS['V5H'],units=513,shards=64),'I2 completion provenance')
    sources=sorted((I2/'private/qc').glob('*/done.json'),key=lambda p:int(p.parent.name))
    need(len(sources)==64 and {p.parent.name for p in sources}=={str(i) for i in range(64)},'QC shard completeness')
    dest=outdir(a.output/'quality_v5i1');db=duckdb.connect()
    db.execute("SET threads=2");db.execute("SET memory_limit='6GB'");db.execute("SET temp_directory="+qliteral(str(a.output/'spill')));db.execute("SET max_temp_directory_size='25GB'")
    cols="pid,ref_qc,n,n_month,n_age,sex_m,sex_f,n_res_uf,extra_res_month,age_incompatible,sex_balanced,flag_ferre_geral,flag_ferre_onco,n_uf_fonte"
    files=[];n=0
    try:
        for mark in sources:
            if not checktime(a):status(a,'QC_BUDGET_STOP',completed=n,planned=64);return 75
            z=rd(mark);verify(z['files'])
            folder=outdir(dest/mark.parent.name);receipt=folder/'done.json';pin=sha(mark)
            if receipt.exists():
                old=rd(receipt);need(old['marker_sha']==pin,'QC shard changed');verify(old['files']);files.extend(old['files']);n+=1;continue
            ds=[]
            for name,key in [('anual','ano'),('historico','escopo')]:
                src=mark.parent/(name+'.parquet');need(info(src) in z['files'],'untracked QC file')
                target=folder/(name+'.parquet');tmp=target.with_suffix('.incoming.parquet')
                if tmp.exists():tmp.unlink()
                query=f"SELECT {key},{cols} FROM read_parquet({qliteral(src)},hive_partitioning=false)"
                db.execute(f"COPY ({query}) TO {qliteral(tmp)} (FORMAT PARQUET,COMPRESSION ZSTD)")
                before=db.execute(f"SELECT count(*) FROM read_parquet({qliteral(src)})").fetchone()[0]
                after,unique=db.execute(f"SELECT count(*),count(DISTINCT (pid,{key})) FROM read_parquet({qliteral(tmp)})").fetchone()
                need(before==after==unique,'QC conservation or unique key')
                os.replace(tmp,target);ds.append(info(target))
            atomic(receipt,dict(marker_sha=pin,files=ds));files.extend(ds);n+=1
            status(a,'QC_RUNNING',completed=n,planned=64)
        need(len(files)==128,'QC output completeness')
        manifest=dict(run_id=a.run_id,source_run=I_RUN,algorithm_pin=I_PIN,files=[dict(path=str(Path(x[0]).relative_to(dest)),bytes=x[1],sha256=sha(x[0])) for x in files],scope='ORIGINAL_APAC_ONLY; annual and separate retrospective windows; observed consistency, not calibrated probability')
        atomic(dest/'manifest.json',manifest)
        status(a,'QC_COMPLETE',completed=64,planned=64,files=128)
    finally:db.close()
    return 0
def verify_qc(a):
    d=a.output/'quality_v5i1';m=rd(d/'manifest.json')
    need(m['run_id']==a.run_id and m['source_run']==I_RUN and m['algorithm_pin']==I_PIN,'QC edition')
    need(len(m['files'])==128,'QC transfer completeness')
    for r in m['files']:
        p=d/r['path'];need(p.resolve().is_relative_to(d.resolve()) and p.stat().st_size==r['bytes'] and sha(p)==r['sha256'],'QC transfer verification')
    atomic(a.output/'QC_READY.json',dict(run_id=a.run_id,source_run=I_RUN,files=128,sha256=sha(d/'manifest.json'),production_ready=False))
    status(a,'QC_TRANSFER_VERIFIED',files=128)
def review(a):
    led=rd(a.output/'LEDGER_READY.json') if (a.output/'LEDGER_READY.json').exists() else None
    qc0=rd(a.output/'QC_READY.json') if (a.output/'QC_READY.json').exists() else None
    pg0=rd(a.output/'pg_status.json') if (a.output/'pg_status.json').exists() else {}
    complete=bool(led and qc0 and pg0.get('status')=='PG_COMPLETE')
    atomic(a.output/'STAGING_REVIEW.json',dict(run_id=a.run_id,created=now(),pid_edition=RUNS,quality_edition=I_RUN,ledger_ready=bool(led),quality_ready=bool(qc0),pg_status=pg0.get('status','NOT_STARTED'),pg_ok=pg0.get('ok'),pg_divergent=pg0.get('divergent'),pg_unverified=pg0.get('unverified'),recent_planned=pg0.get('recent_planned'),recent_ok=pg0.get('recent_ok'),recent_review_ready=bool(led and qc0 and pg0.get('recent_planned') and pg0.get('recent_planned')==pg0.get('recent_ok')),review_ready=complete,production_ready=False,homologation_required=True,authorization_required=True))
    print((a.output/'STAGING_REVIEW.json').read_text())
def pack(a):
    files=['contract.json','plan_status.json','stage_status.json','pg_status.json','pg_reconciliacao.tsv','pcdt_mensal.tsv','source_availability.tsv','LEDGER_READY.json','QC_READY.json','qc_status.json','verify_qc_status.json','STAGING_REVIEW.json']
    # Never include row-level ledgers/IQ or source manifest with private paths.
    with tarfile.open(a.archive.with_suffix('.incoming'),'w:gz') as t:
        for name in files:
            p=a.output/name
            if p.is_file():
                if p.stat().st_size>8*2**20 and name.endswith('.tsv'):
                    # aggregate large reports by year, UF/sub and preserve denominators
                    metrics=['expected_rows','pg_rows','registros','originais','recuperaveis_c','candidatos_m','candidatos_g','episodios_s','isolados_u']
                    g=defaultdict(lambda:[0]*(1+len(metrics)))
                    with p.open() as f:
                        for r in csv.DictReader(f,delimiter='\t'):
                            key=(r['uf'],r['comp'][:4],r['sub'],r.get('status',r.get('procgrp','')),r.get('pcdt',''))
                            v=g[key];v[0]+=1
                            for i,col in enumerate(metrics,1):v[i]+=int(r.get(col) or 0)
                    s=io.StringIO();w=csv.writer(s,delimiter='\t');w.writerow(['uf','ano','sub','status_ou_procgrp','pcdt','units',*metrics]);w.writerows([(*k,*v) for k,v in sorted(g.items())])
                    b=s.getvalue().encode();ti=tarfile.TarInfo(name+'.resumo.tsv');ti.size=len(b);t.addfile(ti,io.BytesIO(b))
                else:t.add(p,arcname=name)
    os.replace(a.archive.with_suffix('.incoming'),a.archive)
def selftest():
    path='am/uf=GO/competencia=202601/source_service=pipeta/source_schema=sia_200801__am/source_table=amgo2601/AMGO2601.dbc.parquet'
    assert source_relation(path,'AM','GO','202601')==('pipeta','sia_200801__am','amgo2601')
    try:source_relation(path,'AM','SP','202601');raise AssertionError()
    except RuntimeError:pass
    j=dict(sub='AM',uf='GO',comp='202601',files=[path],expected={'0604':[3,2]})
    c={('pipeta','sia_200801__am','amgo2601'):{'ap_pripal','ap_cnspcn'}}
    got,exp=pgquery(j,c,lambda svc,sql:[dict(procgrp='0604',n='3',missing='2')])
    assert got==exp
    import tempfile
    with tempfile.TemporaryDirectory() as x:
        p=Path(x)/'a';p.write_bytes(b'abc');q=Path(x)/'b';assert copy_verified(p,q,info(p))==sha(q) and p.read_bytes()==q.read_bytes()
        from types import SimpleNamespace
        root=Path(x)/'source';root.mkdir()
        bases={v:Path(x)/v for v in RUNS};src={}
        for sub in ('AM','AQ','PA'):
            f=root/(sub.lower()+'go2601.parquet');f.write_bytes(b'fixture');src[sub]=[info(f)]
        src['AR']=[]
        for v,base in bases.items():
            base.mkdir();atomic(base/'status.json',dict(run_id=RUNS[v],status=v+'_COMPLETE',months_done=1,months_planned=1))
            m=dict(source=str(root),code=PINS[v])
            if v=='V5H':m['v5g']=sha(bases['V5G']/'manifest.json')
            atomic(base/'manifest.json',m)
            folder=base/'private/month/GO/202601';folder.mkdir(parents=True)
            names=['AM','PA0604'] if v=='V5G' else ['AQ','PA0304']
            fs=[]
            for nm in names:
                f=folder/(nm+'.parquet');f.write_bytes(b'fixture');fs.append(info(f))
            def cr(sub,p,n):return dict(sub=sub,procgrp=p,registros=n,pcdt='X')
            counts=[cr('AM','0604',1),cr('AQ','0304',1),cr('PA','0604',1)] if v=='V5G' else [cr('AQ','0304',1),cr('PA','0304',1)]
            atomic(folder/'done.json',dict(fp=dict(uf='GO',comp='202601',code=PINS[v],sources=src),files=fs,counts=counts,n_am=1,n_pa=1,rows={nm:1 for nm in names}))
        h=bases['V5H'];atomic(h/'audit_status.json',dict(status='AUDIT_COMPLETE',completed=1,planned=1))
        (h/'auditoria_ledgers.tsv').write_text('status\tinvalid\toverlap\trows\nOK\t0\t0\t4\n')
        a=SimpleNamespace(output=outdir(Path(x)/'staging'),mode='plan',run_id='fixture')
        plan(a,bases,expected_months=1,expected_quality=0)
        assert rd(a.output/'stage_plan.json')['rows']==4
        assert len(rd(a.output/'pg_plan.json')['jobs'])==3
    print('SELFTEST_OK V5J: exact source mapping, aggregate comparison, verified copy')
def main():
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('plan','stage','pg','qc','verify_qc','review','pack','self-test'));p.add_argument('--output',type=Path);p.add_argument('--run-id',default='20270101_v5j');p.add_argument('--deadline',type=int,default=1798905600);p.add_argument('--retry-unverified',action='store_true');p.add_argument('--archive',type=Path)
    a=p.parse_args()
    if a.mode=='self-test':selftest();return
    a.output=outdir(a.output);need(a.archive is not None if a.mode=='pack' else True,'archive required')
    if a.mode=='pack':pack(a);return
    try:
        status(a,a.mode.upper()+'_START')
        rc=globals()[a.mode](a) or 0
        raise SystemExit(rc)
    except Exception as e:
        status(a,a.mode.upper()+'_FAILED',error=type(e).__name__,detail=str(e));raise
if __name__=='__main__':main()
