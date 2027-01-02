#!/usr/bin/env python3
"""Publish the audited V5K as private, independently materialized Parquet
sidecars. No raw replacement, no SABEIS write, no ML promotion."""
import argparse,csv,datetime,fcntl,hashlib,json,os,re,shutil,tarfile,tempfile,time
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED
os.umask(0o077)
RUN='20270102_v5k'
PARENT='20270101_v5k'
ROOT=Path('/dados/abertos/suslabx/silver/erlen_pid')
CAND=Path('/dados/abertos/suslabx/staging/erlen_pid')/PARENT/'candidate'
SOURCE=CAND.parent.parent/'20270101_v5j'
V5K_SHA='db7c5fc6cded6e080c0b423b88da07b4e5ef09d4e9d2f750e246c1f76621bb4c'
CAT_SHA='63f6e0ad87712332eb2531a0a4773382e1a07044bab9246e781ad8dc1ec9536b'
PLAN_SHA='b158816a3c3ccd3a38ed736f0cda19545b6ac9b01cb9365bba1e1de7fe4c6797'
TOTALS=dict(registros=1016636256,originais=437432275,recuperaveis_c=507564206,episodios_s=0,isolados_u=71639775,candidatos_m=723569,candidatos_g=1415141)
TRIAGE={'PRIORIDADE_ORIGINAL_80':43703,'PRIORIDADE_ADMIN_IQ_OBS_80':21613,'REVISAR_IQ':18909,'COBERTURA_INSUFICIENTE':9066}
UF=set('AC AL AP AM BA CE DF ES GO MA MG MS MT PA PB PE PI PR RJ RN RO RR RS SC SE SP TO'.split())
KEYS=('uf','competencia','sub','source_file','source_row','row_id','pcdt','procgrp')
def need(x,msg):
    if not x:raise RuntimeError(msg)
def now():return datetime.datetime.now().astimezone().isoformat()
def rd(p):return json.loads(Path(p).read_text())
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        for b in iter(lambda:f.read(4<<20),b''):h.update(b)
    return h.hexdigest()
def atomic(p,x):
    p=Path(p);t=p.with_name(p.name+'.tmp')
    with t.open('w') as f:
        json.dump(x,f,ensure_ascii=False,indent=2,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(t,p)
def private(p):
    p=Path(p);p.mkdir(parents=True,exist_ok=True,mode=0o700)
    need(p.is_dir() and not p.is_symlink() and p.stat().st_uid==os.getuid() and not p.stat().st_mode&0o077,'private path required: '+str(p))
    return p
def q(x):return "'"+str(x).replace("'","''")+"'"
def pq(p):return f'read_parquet({q(p)},hive_partitioning=false)'
def met(p):
    s=p.stat();return dict(bytes=s.st_size,sha256=sha(p))
def file_ok(p,r):
    return p.is_file() and not p.is_symlink() and p.stat().st_size==r['bytes'] and sha(p)==r['sha256']
def copy(src,dst,r):
    need(src.is_file() and not src.is_symlink() and src.stat().st_size==r['bytes'],'source copy metadata')
    private(dst.parent);t=dst.with_name(dst.name+'.tmp')
    h=hashlib.sha256()
    with open(src,'rb') as f,open(t,'wb') as g:
        for b in iter(lambda:f.read(4<<20),b''):h.update(b);g.write(b)
        g.flush();os.fsync(g.fileno())
    need(h.hexdigest()==r['sha256'] and file_ok(t,r),'copy digest')
    os.replace(t,dst)
    return dict(path=None,**met(dst))
def gate():
    ready=rd(CAND/'READY_FOR_REVIEW.json');m=rd(CAND/'manifest.json');rv=rd(CAND.parent/'finalize_status.json');au=rd(CAND.parent/'audit_status.json');ca=rd(CAND.parent/'catalog_status.json')
    need(sha(CAND/'manifest.json')==ready['manifest_sha']==rv['manifest_sha']==V5K_SHA,'candidate identity')
    need(sha(CAND/'catalogo_pcdt.tsv')==ready['catalog_sha']==m['catalog_sha']==CAT_SHA,'catalog identity')
    need(sha(CAND/'views.sql')==ready['views_sha'] and sha(CAND/'index.html')==ready['monitor_sha'],'candidate artifacts')
    need(rv['status']=='V5K_READY_FOR_REVIEW' and au['status']=='AUDIT_COMPLETE' and au['completed']==au['planned']==6048 and ca['status']=='CATALOG_COMPLETE' and ca['quality_files']==128 and rv['triage']==TRIAGE,'V5K gate')
    need(all(s['run_id']==PARENT and s['test_consumed'] is False and s['production_ready'] is False for s in (rv,au,ca)),'edition or independence')
    need(all(au['totals'][k]==v==rv['totals'][k]==m['totals'][k] for k,v in TOTALS.items()) and au['totals']['erros']==0 and au['totals']['c_correto']==TOTALS['recuperaveis_c'] and au['totals']['original_correto']==TOTALS['originais'],'audit totals')
    need(m['storage']==str(SOURCE) and m['source_plan_sha']==PLAN_SHA and m['parent']=='20270101_v5j' and m['test_consumed'] is False,'source lineage')
    fs=m['files'];need(len(fs)==30274 and len({r['path'] for r in fs})==len(fs),'source file inventory')
    need(sum(r['rows'] for r in fs if r['path'].startswith('ledger/'))==TOTALS['registros'] and sum(r['path'].startswith('ledger/') for r in fs)==29579,'ledger inventory')
    for r in fs:
        path=r['path'];p=SOURCE/path
        ok=re.fullmatch(r'ledger/uf=([A-Z]{2})/competencia=(20\d{2}(?:0[1-9]|1[0-2]))/(AM|AQ|AR|PA0604|PA0304)\.parquet',path)
        if ok:need(ok[1] in UF and isinstance(r['rows'],int),'invalid partition')
        else:need(re.fullmatch(r'quality/V5[GH]/[A-Z]{2}_(?:20\d{2}|HIST|RECENT)/clusters\.parquet|quality_v5i1/\d{1,2}/(?:anual|historico)\.parquet',path),'unknown source artifact')
        need(p.resolve().is_relative_to(SOURCE.resolve()) and p.is_file() and not p.is_symlink() and p.stat().st_size==r['bytes'] and p.stat().st_mtime_ns==r['mtime_ns'],'source changed after audit')
    return m
def split(db,src,dst,r):
    rel=r['path'].removeprefix('ledger/')
    need(file_ok(src,r),'staged ledger digest')
    a=dst/'admin'/rel;e=dst/'experimental'/rel;private(a.parent)
    # Validate class counters and then materialize the two physical layers.
    x=db.execute(f"""SELECT count(*),
    count(*) FILTER(WHERE classe_base='ORIGINAL'),count(*) FILTER(WHERE classe_base='C'),
    count(*) FILTER(WHERE classe_base='S'),count(*) FILTER(WHERE classe_base='U'),
    count(*) FILTER(WHERE classe_experimental='M'),count(*) FILTER(WHERE classe_experimental='G'),
    count(*) FILTER(WHERE classe_base IS NULL OR classe_base NOT IN ('ORIGINAL','C','S','U') OR pid_base IS NULL
        OR (classe_experimental IN ('M','G') AND (classe_base NOT IN ('S','U') OR pid_experimental IS NULL))
        OR (classe_experimental NOT IN ('M','G') AND (classe_experimental IS DISTINCT FROM classe_base OR pid_experimental IS DISTINCT FROM pid_base)))
    FROM {pq(src)}""").fetchone()
    need(x[0]==r['rows']==sum(x[1:5]) and x[-1]==0,'ledger class invariant')
    projection=','.join(KEYS)+",CASE WHEN classe_base IN ('ORIGINAL','C') THEN pid_base END pid_admin,classe_base,chave_avaliada,conflito_chave,cnspcn_ausente,formato_outro"
    def export(dest,select,expected):
        private(dest.parent);tmp=dest.with_suffix('.tmp.parquet')
        if tmp.exists():tmp.unlink()
        db.execute(f'COPY ({select}) TO {q(tmp)} (FORMAT PARQUET, COMPRESSION ZSTD)')
        need(db.execute(f'SELECT count(*) FROM {pq(tmp)}').fetchone()[0]==expected,'written rows')
        with tmp.open('rb') as f:os.fsync(f.fileno())
        os.replace(tmp,dest)
        return dict(path=str(dest.relative_to(dst)),rows=expected,**met(dest))
    files=[export(a,f'SELECT {projection} FROM {pq(src)}',x[0])]
    good=db.execute(f"""SELECT count(*) FILTER(WHERE pid_admin IS NOT NULL),count(*) FILTER(WHERE classe_base IN ('S','U') AND pid_admin IS NOT NULL),
        count(*) FILTER(WHERE classe_base IN ('ORIGINAL','C') AND NOT starts_with(pid_admin,'R_')) FROM {pq(a)}""").fetchone()
    need(good==(x[1]+x[2],0,0),'admin projection invariant')
    ac=db.execute(f"SELECT {','.join('count(*) FILTER(WHERE classe_base='+q(c)+')' for c in ('ORIGINAL','C','S','U'))} FROM {pq(a)}").fetchone()
    need(ac==x[1:5],'admin class counts')
    if x[5]+x[6]:
        files.append(export(e,f"""SELECT {','.join(KEYS)},pid_experimental,classe_experimental,status_exp,
                  q_vpp_dev05,q_vpp_dev20 FROM {pq(src)} WHERE classe_experimental IN ('M','G')""",x[5]+x[6]))
        ec=db.execute(f"SELECT count(*) FILTER(WHERE classe_experimental='M'),count(*) FILTER(WHERE classe_experimental='G'),count(*) FILTER(WHERE classe_experimental NOT IN ('M','G') OR pid_experimental IS NULL) FROM {pq(e)}").fetchone()
        need(ec==(x[5],x[6],0),'experimental projection')
    elif e.exists():raise RuntimeError('unexpected experimental output')
    need(src.stat().st_size==r['bytes'] and src.stat().st_mtime_ns==r['mtime_ns'],'source changed while publishing')
    return dict(files=files,totals=dict(zip(TOTALS,x[:7])))
def status(a,s,**kv):
    atomic(a.root/'publication_status.json',dict(status=s,release=RUN,candidate=PARENT,updated=now(),manifest_candidate_sha=V5K_SHA,production_ready=s=='PRODUCTION_ACTIVE',test_consumed=False,independent_test_required=True,**kv))
    print(s,kv,flush=True)
def receipt(r):return hashlib.sha256(r['path'].encode()).hexdigest()+'.json'
def done_record(dst,r):
    p=dst/'.receipts'/receipt(r)
    if not p.exists():return None
    z=rd(p);need(z['source']==r and z['code']==sha(__file__),'receipt lineage')
    for f in z['files']:
        need(file_ok(dst/f['path'],f),'materialized receipt mismatch')
    return z
def batch(a,dst,rs):
    import duckdb
    db=duckdb.connect()
    try:
        db.execute('SET threads=3');db.execute("SET memory_limit='8GB'");db.execute("SET preserve_insertion_order=false")
        out=[]
        for r in rs:
            if time.time()>=a.deadline-120:break
            need(shutil.disk_usage(dst).free>150*10**9,'disk reserve')
            src=SOURCE/r['path']
            if r['path'].startswith('ledger/'):z=split(db,src,dst,r)
            else:
                dest=dst/r['path'];copy(src,dest,r);z=dict(files=[dict(path=r['path'],rows=None,**met(dest))],totals={})
            z.update(source=r,code=sha(__file__))
            atomic(dst/'.receipts'/receipt(r),z);out.append(z)
        return out
    finally:db.close()
def catalogue(dst):
    import duckdb
    for n in ('catalogo_pcdt.tsv','resumo_ano.tsv','disponibilidade.tsv'):
        src=CAND/n;copy(src,dst/n,met(src))
    p=dst/'catalogo_pcdt.tsv';groups=Counter();n=0
    with p.open() as f,(dst/'coortes_prioritarias.tsv').open('w') as g,(dst/'coortes_revisao.tsv').open('w') as h:
        rr=csv.DictReader(f,delimiter='\t');w=csv.DictWriter(g,rr.fieldnames,delimiter='\t');v=csv.DictWriter(h,rr.fieldnames,delimiter='\t')
        w.writeheader();v.writeheader()
        for r in rr:
            groups[r['triagem_v5k']]+=1;n+=int(r['registros'])
            (w if r['triagem_v5k'].startswith('PRIORIDADE') else v).writerow(r)
    need(groups==TRIAGE and n==TOTALS['registros'],'catalogue totals')
    db=duckdb.connect()
    try:
        # Explicit string columns avoid loss of PCDT codes and leading zeros.
        query=f"SELECT * FROM read_csv({q(p)}, delim='\t',header=true,all_varchar=true)"
        fields=['registros','originais','recuperaveis_c','episodios_s','isolados_u','candidatos_m','candidatos_g','original_avaliado','original_consistente','iq_admin_avaliado','iq_admin_obs95','iq_admin_conflito','c_auditado','original_auditado']
        rep=','.join(f'cast("{c}" AS BIGINT) AS "{c}"' for c in fields)+','+','.join(f'cast("{c}" AS DOUBLE) AS "{c}"' for c in ('pct_admin','pct_original_consistente','pct_iq_admin_obs95'))
        db.execute(f"COPY (SELECT * REPLACE({rep}) FROM ({query})) TO {q(dst/'catalogo_pcdt.parquet')} (FORMAT PARQUET,COMPRESSION ZSTD)")
        need(db.execute(f"SELECT count(*),sum(registros) FROM {pq(dst/'catalogo_pcdt.parquet')}").fetchone()==(93291,TOTALS['registros']),'Parquet catalogue count')
    finally:db.close()
def views(dst,final):
    # Version-pinned views; no catalogue write on invocation until consumer runs SQL.
    a=pq(final/'admin/uf=*/competencia=*/*.parquet');e=pq(final/'experimental/uf=*/competencia=*/*.parquet')
    annual=pq(final/'quality_v5i1/*/anual.parquet');hist=pq(final/'quality_v5i1/*/historico.parquet')
    iq=f"read_parquet({q(final/'quality/V5*/*/clusters.parquet')},hive_partitioning=false,union_by_name=true,filename=true)"
    (dst/'views.sql').write_text(f"""-- V5K: private, controlled administrative release.
CREATE OR REPLACE VIEW erlen_pid AS SELECT * FROM {a};
CREATE OR REPLACE VIEW erlen_pid_experimental AS SELECT * FROM {e};
CREATE OR REPLACE VIEW erlen_pid_catalogo AS SELECT * FROM {pq(final/'catalogo_pcdt.parquet')};
CREATE OR REPLACE VIEW erlen_pid_ref_qc_anual AS SELECT * FROM {annual};
CREATE OR REPLACE VIEW erlen_pid_ref_qc_historico AS SELECT * FROM {hist};
CREATE OR REPLACE VIEW erlen_pid_iq AS SELECT regexp_extract(filename,'quality/(V5[GH])/([^/]+)/',1) versao_iq,
 regexp_extract(filename,'quality/(V5[GH])/([^/]+)/',2) escopo_iq,* EXCLUDE(filename) FROM {iq};
CREATE OR REPLACE VIEW erlen_pid_admin_qc AS
 SELECT a.*,q.ref_qc referencia_qc_anual,q.n referencia_n,q.n_month referencia_n_meses
 FROM erlen_pid a LEFT JOIN erlen_pid_ref_qc_anual q
 ON a.pid_admin=q.pid AND left(a.competencia,4)=cast(q.ano AS VARCHAR);
""")
def verify_release(final):
    rr=rd(final/'READY.json');m=rd(final/'manifest.json')
    need(rr['manifest_sha']==sha(final/'manifest.json') and m['candidate_sha']==V5K_SHA and m['totals']==TOTALS and m['release']==RUN,'release manifest')
    for f in m['files']:need(file_ok(final/f['path'],f),'release file changed')
    return m
def current(root):
    p=root/'current'
    if p.is_symlink():
        v=os.readlink(p);need(re.fullmatch(r'releases/[A-Za-z0-9_-]+',v) and (root/v).is_dir() and not (root/v).is_symlink(),'unknown current target')
        return v
    need(not p.exists(),'current is not a symlink');return None
def activate(a,final,m):
    target='releases/'+RUN;prior=current(a.root);intent=a.root/('activation_'+RUN+'.json')
    if intent.exists():
        i=rd(intent);need(i['target']==target and i['manifest_sha']==sha(final/'manifest.json') and prior in (i['previous'],target),'activation conflict')
    else:
        i=dict(release=RUN,previous=prior,target=target,manifest_sha=sha(final/'manifest.json'),created=now(),phase='INTENT')
        atomic(intent,i)
    if prior!=target:
        temp=a.root/('.current_'+RUN+'.incoming')
        if temp.is_symlink():temp.unlink()
        need(not temp.exists(),'pointer temporary conflict')
        os.symlink(target,temp);os.replace(temp,a.root/'current')
    need(current(a.root)==target,'activation pointer')
    i.update(phase='ACTIVE',activated=now());atomic(intent,i)
    status(a,'PRODUCTION_ACTIVE',path=str(final),current=str(a.root/'current'),previous_current=i['previous'],totals=m['totals'],manifest_sha=i['manifest_sha'],scientific_status='ADMIN_RULE_REPRODUCIBLE; M/G EXPERIMENTAL; IQ NOT CALIBRATED')
def publish(a):
    m=gate();releases=private(a.root/'releases');final=releases/RUN
    if final.exists():
        v=verify_release(final)
        if a.activate:activate(a,final,v)
        else:status(a,'RELEASE_READY',path=str(final),totals=TOTALS)
        return 0
    dst=private(releases/('.'+RUN+'.incoming'));private(dst/'.receipts')
    bind=dst/'build.json';lineage=dict(candidate_sha=V5K_SHA,code=sha(__file__),release=RUN)
    if bind.exists():need(rd(bind)==lineage,'build lineage')
    else:atomic(bind,lineage)
    todo=[];outputs=[];tot=Counter();n=0
    def add(z):
        nonlocal n
        n+=1;outputs.extend(z['files']);tot.update(z['totals'])
    for r in m['files']:
        z=done_record(dst,r)
        if z:add(z)
        else:todo.append(r)
    status(a,'PUBLISHING',completed=n,planned=len(m['files']),totals=dict(tot))
    ix=0
    with ThreadPoolExecutor(max_workers=2) as ex:
        pending=set()
        while ix<len(todo) or pending:
            while ix<len(todo) and len(pending)<2 and time.time()<a.deadline-120:
                av=int(re.search(r'^MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text(),re.M)[1])
                if av<5*1024**2:break
                pending.add(ex.submit(batch,a,dst,todo[ix:ix+40]));ix+=40
            if not pending:break
            done,pending=wait(pending,timeout=30,return_when=FIRST_COMPLETED)
            for f in done:
                for z in f.result():add(z)
            if done:status(a,'PUBLISHING',completed=n,planned=len(m['files']),totals=dict(tot))
    if n!=len(m['files']):
        status(a,'PUBLISH_PARTIAL',completed=n,planned=len(m['files']),totals=dict(tot));return 75
    need(dict(tot)==TOTALS and len({r['path'] for r in outputs})==len(outputs),'release totals')
    need(sum(r['rows'] for r in outputs if r['path'].startswith('admin/'))==TOTALS['registros'],'admin count')
    need(sum(r['rows'] for r in outputs if r['path'].startswith('experimental/'))==TOTALS['candidatos_m']+TOTALS['candidatos_g'],'experimental count')
    catalogue(dst);views(dst,final)
    for f in ('catalogo_pcdt.tsv','catalogo_pcdt.parquet','coortes_prioritarias.tsv','coortes_revisao.tsv','resumo_ano.tsv','disponibilidade.tsv','views.sql'):
        outputs.append(dict(path=f,rows=None,**met(dst/f)))
    manifest=dict(release=RUN,created=now(),candidate=PARENT,candidate_sha=V5K_SHA,data_edition=m['data_edition'],quality_edition=m['quality_edition'],code=sha(__file__),totals=TOTALS,triage=TRIAGE,
      validation='ADMINISTRATIVE_RULE_REPRODUCTION_ONLY; M/G NOT HOMOLOGATED',independent_test_required=True,test_consumed=False,
      access='PRIVATE RESTRICTED; PSEUDONYMS NOT ANONYMOUS; no web publication',files=outputs)
    atomic(dst/'manifest.json',manifest);atomic(dst/'READY.json',dict(release=RUN,manifest_sha=sha(dst/'manifest.json'),ready_for_activation=True))
    need(not final.exists(),'release collision')
    for f in outputs:os.chmod(dst/f['path'],0o400)
    os.replace(dst,final)
    if a.activate:activate(a,final,manifest)
    else:status(a,'RELEASE_READY',path=str(final),totals=TOTALS)
    return 0
def rollback(a):
    i=rd(a.root/('activation_'+RUN+'.json'))
    need(i['phase']=='ACTIVE' and current(a.root)==i['target'],'not active or pointer changed')
    p=a.root/'current';old=i['previous']
    if old is None:p.unlink()
    else:
        need((a.root/old).is_dir() and not (a.root/old).is_symlink(),'previous release unavailable')
        t=a.root/('.rollback_'+RUN+'.incoming');need(not t.exists() and not t.is_symlink(),'rollback temp exists')
        os.symlink(old,t);os.replace(t,p)
    i.update(phase='ROLLED_BACK',rolled_back=now());atomic(a.root/('activation_'+RUN+'.json'),i)
    status(a,'ROLLED_BACK',current=old)
def pack(a):
    final=a.root/'releases'/RUN
    with tarfile.open(str(a.archive)+'.incoming','w:gz') as t:
        for p in (a.root/'publication_status.json',a.root/('activation_'+RUN+'.json'),final/'READY.json',final/'resumo_ano.tsv',final/'coortes_prioritarias.tsv',final/'coortes_revisao.tsv',final/'disponibilidade.tsv'):
            if p.is_file():t.add(p,arcname=p.name)
    os.replace(str(a.archive)+'.incoming',a.archive)
def selftest():
    import duckdb
    with tempfile.TemporaryDirectory() as t:
        p=Path(t);db=duckdb.connect()
        src=p/'src.parquet'
        db.execute(f"""COPY (SELECT 'GO' uf,'202601' competencia,'AM' sub,'fixture' source_file,i source_row,'row'||i row_id,'P' pcdt,'0604' procgrp,
             b classe_base,p pid_base,x classe_experimental,e pid_experimental,'TEST' status_exp,true chave_avaliada,false conflito_chave,false cnspcn_ausente,false formato_outro,
             NULL::DOUBLE q_vpp_dev05,NULL::DOUBLE q_vpp_dev20 FROM (VALUES (0,'ORIGINAL','R_A','ORIGINAL','R_A'),(1,'C','R_B','C','R_B'),(2,'U','U_C','M','R_A'),(3,'U','U_D','G','G_X')) t(i,b,p,x,e)) TO {q(src)} (FORMAT PARQUET)""")
        r=dict(path='ledger/uf=GO/competencia=202601/AM.parquet',rows=4,mtime_ns=src.stat().st_mtime_ns,**met(src));dst=private(p/'out')
        z=split(db,src,dst,r);need(z['totals']==dict(registros=4,originais=1,recuperaveis_c=1,episodios_s=0,isolados_u=2,candidatos_m=1,candidatos_g=1),'split totals')
        need(db.execute(f"SELECT count(pid_admin) FROM {pq(dst/z['files'][0]['path'])}").fetchone()[0]==2,'candidate leak')
        # Exercise the consumer SQL and pointer switch with a synthetic release.
        db.execute(f"COPY (SELECT 'P' pcdt) TO {q(dst/'catalogo_pcdt.parquet')} (FORMAT PARQUET)")
        k=private(dst/'quality_v5i1/0')
        db.execute(f"COPY (SELECT 'R_A' pid,'2026' ano,'CONSISTENTE_OBSERVADA' ref_qc,3 n,3 n_month) TO {q(k/'anual.parquet')} (FORMAT PARQUET)")
        db.execute(f"COPY (SELECT 'R_A' pid,'HIST' escopo) TO {q(k/'historico.parquet')} (FORMAT PARQUET)")
        k=private(dst/'quality/V5G/GO_2026')
        db.execute(f"COPY (SELECT 'R_A' ref,'ADMIN' camada) TO {q(k/'clusters.parquet')} (FORMAT PARQUET)")
        views(dst,dst);db.execute((dst/'views.sql').read_text())
        need(db.execute('SELECT count(*),count(pid_admin) FROM erlen_pid').fetchone()==(4,2),'consumer admin')
        need(db.execute('SELECT count(*) FROM erlen_pid_experimental').fetchone()[0]==2,'consumer experimental')
        need(db.execute('SELECT count(*) FROM erlen_pid_admin_qc').fetchone()[0]==4,'quality grain')
        from types import SimpleNamespace
        pub=private(p/'pub');releases=private(pub/'releases');old=private(releases/'prior');new=private(releases/RUN)
        atomic(new/'manifest.json',{'synthetic':True});os.symlink('releases/prior',pub/'current')
        a=SimpleNamespace(root=pub);activate(a,new,{'totals':TOTALS});need(current(pub)=='releases/'+RUN,'activation fixture')
        rollback(a);need(current(pub)=='releases/prior','rollback fixture')
    print('SELFTEST_OK V5K publication: physical separation, administrative counts, abstention, M/G isolation, views, atomic activation and rollback',flush=True)
def main():
    p=argparse.ArgumentParser();p.add_argument('mode',choices=('self-test','publish','pack','rollback'));p.add_argument('--activate',action='store_true');p.add_argument('--hours',type=float,default=12);p.add_argument('--archive',type=Path)
    a=p.parse_args()
    if a.mode=='self-test':selftest();return
    need(os.uname().nodename.split('.')[0]=='bureta','Bureta only')
    a.root=private(ROOT);a.deadline=time.time()+a.hours*3600
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    with (a.root/'.publication.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:raise SystemExit(globals()[a.mode](a) or 0)
        except Exception as e:status(a,'PUBLICATION_FAILED',error=type(e).__name__,detail=str(e)[:300]);raise
if __name__=='__main__':main()
