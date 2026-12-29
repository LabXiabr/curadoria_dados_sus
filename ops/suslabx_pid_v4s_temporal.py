#!/usr/bin/env python3
"""V4S GO/SP frozen temporal target-only validation, NOT strict homologation.
No fitting, thresholds or PID changes. Previous supervised target groups are
excluded; candidate-only exposure is allowed and explicitly acknowledged.
Reserve 90-99 and complementary 0-89 are reported separately, not conflated.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='1'
import argparse,contextlib,gc,json,shutil,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np,pandas as pd
import suslabx_pid_v4r_homologacao as r
q=r.q;p=r.p;o=r.o;n=r.n;g=r.g;b=r.b;d=r.d;e=r.e;f=r.f;m=q.m;l=q.l
need=r.need;sha=r.sha;log=r.log;scalar=r.scalar
R_PIN='16c522b8d3b7ed06c19f2235836fb7c12ae35393524c513abea49c02fcf881b7'
Z=('LATE','TEST','CAL','FIT_B','FIT_A')
PARTS=('RESERVE90','OTHER89')
def status(a,state,**kw):
    e.atomic(a.output/'status.json',dict(status=state,uf=a.uf,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        validation='TARGET_ONLY_TEMPORAL_NOT_STRICT',production_assignments=0,independent_test_required=True,
        target_only_opened=(a.p/'opened.json').exists(),test_consumed=False,**kw))
def exposure(a):
    # Use the V4R inventory to enumerate past artefacts, but do NOT exclude
    # refs solely because they occurred as distractors. Exclude all prior truth
    # or sample refs, old consumed reserves, V4Q SP and the V4R tiny test.
    old=r.exposure_files(a);paths={Path(x[0]) for x in old if Path(x[0]).name not in ('pairs.parquet','features.parquet')}
    for prev in (a.v4qsp,a.v4r):
        need(prev.is_dir(),'missing prior output '+str(prev))
        paths.update((prev/'private'/'samples').glob('*.parquet'))
        paths.update(prev.glob('**/targets.parquet'))
    if a.uf=='SP':
        go=q.ROOT/'pid_v4s_go_20261225'/'private'/'sample_inventory.json'
        need(go.is_file(),'GO sample inventory required before SP')
        iv=e.loadj(go);b.verify(iv['artifacts']);paths.update(Path(x[0]) for x in iv['artifacts'])
    need(len(paths)>30,'target inventory incomplete')
    return [b.stat(x) for x in sorted(paths)]
def select(a,plans,src):
    mark=a.p/'sample_inventory.json';out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    if mark.exists():
        z=e.loadj(mark);need(z['manifest']==a.msha,'sample inventory');b.verify(z['artifacts']);return z
    db=g.connect(a,a.output/'spill')
    try:
        db.execute('CREATE TEMP TABLE prior(ref VARCHAR)').fetchall()
        for x in src:
            path=Path(x[0]);rel=b.pq([path]);cols={z[0] for z in db.execute('DESCRIBE SELECT * FROM '+rel).fetchall()}
            # For target tables truth takes precedence over any candidate ref.
            c='truth' if 'truth' in cols else 'ref'
            need(c in cols,'missing target label column '+str(path))
            db.execute(f'INSERT INTO prior SELECT DISTINCT CAST({c} AS VARCHAR) FROM {rel} WHERE {c} IS NOT NULL').fetchall()
        db.execute('CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM prior').fetchall()
        nn=scalar(db,'SELECT count(*) FROM excluded');db.execute('DROP TABLE prior').fetchall()
        left={'KNOWN':a.known_cap,'NATURAL':a.unknown_cap,'MASKED':a.unknown_cap}
        cap=a.max_groups;samples=[];rows=[];arts=[]
        for z,pl in plans.items():
            ap,tp,aa,ta=d.paths(a,pl)
            db.execute(f"CREATE OR REPLACE TEMP TABLE hist AS SELECT DISTINCT e.ref FROM {b.pq(ap)} e JOIN {b.pq(aa)} a USING(ref) WHERE a.ok").fetchall()
            db.execute(f"""CREATE OR REPLACE TEMP TABLE pop AS SELECT t.eid,t.ref
                FROM {b.pq(tp)} t JOIN {b.pq(ta)} a USING(ref) WHERE a.ok
                QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4s_ep:'||t.eid),t.eid)=1""").fetchall()
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS SELECT t.eid,t.ref,
                CASE WHEN h.ref IS NULL THEN 'NATURAL' WHEN hash('v3_open:'||t.ref)%5=0 THEN 'MASKED' ELSE 'KNOWN' END reason,
                CASE WHEN {g.bucket('t.ref')}>=90 THEN 'RESERVE90' ELSE 'OTHER89' END partition
                FROM pop t LEFT JOIN hist h USING(ref) WHERE NOT EXISTS(SELECT 1 FROM excluded x WHERE x.ref=t.ref)""").fetchall()
            # Within each temporal window mix strata by sampling balanced caps
            # before opening any scores; later windows have chronological priority.
            for part in PARTS:
                for reason in r.REASONS:
                    sql0=f' WHERE partition={b.q(part)} AND reason={b.q(reason)}'
                    av=scalar(db,'SELECT count(*) FROM elig'+sql0)
                    sz=min(av,left[reason],cap);left[reason]-=sz;cap-=sz
                    rows.append(dict(uf=a.uf,scenario=z,partition=part,reason=reason,eligible=av,selected=sz))
                    log('SAMPLE',a.uf,z,part,reason,sz,'/',av)
                    for i in range(0,sz,a.chunk):
                        nm=f'{z}_{part}_{reason}_M{i//a.chunk:03d}';sp=out/(nm+'.parquet');size=min(a.chunk,sz-i)
                        sql=f"SELECT eid,ref FROM elig {sql0} ORDER BY hash('v4s_select:{a.uf}:{z}:{part}:{reason}:'||ref),ref LIMIT {size} OFFSET {i}"
                        b.copy(db,sp,sql);arts.append(b.stat(sp))
                        need(scalar(db,f'SELECT count(*) FROM {b.pq([sp])} JOIN excluded USING(ref)')==0,'prior target overlap')
                        db.execute(f'INSERT INTO excluded SELECT ref FROM {b.pq([sp])}').fetchall()
                        samples.append(dict(name=nm,scenario=z,partition=part,reason=reason,groups=size,path=str(sp)))
        if arts:
            rr=b.pq([Path(z[0]) for z in arts])
            x,y=db.execute(f'SELECT count(*),count(DISTINCT ref) FROM {rr}').fetchall()[0]
            need(x==y==sum(z['groups'] for z in samples),'selected target grain')
        b.verify(src);z=dict(manifest=a.msha,prior_targets=nn,rows=rows,samples=samples,artifacts=arts)
        e.atomic(mark,z);b.save_tsv(a.output/'amostragem.tsv',rows);return z
    finally:db.close()
def verify_sp(a):
    qm=e.loadj(a.v4qsp/'manifest.json');qs=e.loadj(a.v4qsp/'status.json')
    need(qm['code']==r.Q_MODULE and qs['status']=='V4Q_SP_COMPLETE' and qs['production_assignments']==0 and not qs['test_consumed'],'SP V4Q provenance')
    js,ks,pins=l.establish(a);ls=e.loadj(a.v4l/'status.json');lm=e.loadj(a.v4l/'manifest.json')
    need(lm['code']==m.L_PIN and lm['parents']==pins and ls['status']=='V4L_COMPLETE' and ls['production_assignments']==0 and not ls['test_consumed'],'SP V4L provenance')
    a.gg=SimpleNamespace(msha=a.gsha);a.ll=SimpleNamespace(msha=sha(a.v4l/'manifest.json'));a.feature_names=pd.read_csv(a.v4l/'atributos.tsv',sep='\t').name.tolist()
    pol=m.freeze(a,js,ks,ls)
    need(qm['parents']==pins and qm['l']==a.ll.msha and qm['l_status']==sha(a.v4l/'status.json') and qm['models']==a.model_markers and qm['policies']==json.loads(json.dumps(pol)) and qm['feature_names']==a.feature_names,'frozen SP differs')
    idx=e.loadj(a.v4g/'private'/'rank_index.json');need(idx['manifest']==a.gsha,'rank index');b.verify(idx['files'])
    return pol,idx,dict(q_manifest=sha(a.v4qsp/'manifest.json'),q_status=sha(a.v4qsp/'status.json'),models=a.model_markers,policies=pol,feature_names=a.feature_names)
def sidecars_go(a):
    src=a.v4n/'private'/'sidecar';out=a.p/'sidecar';out.mkdir(exist_ok=True,mode=0o700)
    if src.is_dir():
        for pp in src.glob('GO_*.parquet'):
            if not pp.with_suffix('.json').is_file():continue
            for ss in (pp,pp.with_suffix('.json')):
                dst=out/ss.name
                if not dst.exists():dst.symlink_to(ss)
def pcdt_membership(cids):
    if cids is None or isinstance(cids,float):return []
    return sorted({o.CID_MAP[x] for x in cids if x in o.CID_MAP})
def score_sp(a,sp,pl,held,side,pol,svd,idx):
    nm=sp['name'];out=a.p/'blocks'/nm;out.mkdir(exist_ok=True,parents=True,mode=0o700)
    base,t,feat,v3=g.pair_block(a,pl,Path(sp['path']),held,out/'v3',out/'v4',side,sp['groups'],False)
    db=g.connect(a,a.output/'spill')
    try:pp,tt,fs=f.load_block(a,db,nm,(base,t,feat,v3),pl,svd)
    finally:db.close()
    # Feature order, model weights and chain are exactly those of V4Q SP.
    pc=tt[['eid','cids']].copy();pc['pcdts']=pc.cids.map(pcdt_membership);pc=pc[['eid','pcdts']]
    full,meta=m.rank_frames(a,pp,tt,fs,idx);del pp,tt;gc.collect()
    rr=m.infer(a,'CAL',full,meta,pol,out/'infer').merge(pc,on='eid',how='left',validate='one_to_one')
    del full,meta;gc.collect()
    return rr
def diag(t,mask):
    zz=r.metrics(t,mask)
    # Conditions met in this diagnostic sample cannot homologate anything.
    zz['criteria_05_math']=zz.pop('homologation_05')
    zz['evidence_math']=zz.pop('evidence')
    zz['strict_homologation']=False
    return zz
def layers(a,t,fr):
    if a.uf=='GO':
        with patch.object(p,'rule',side_effect=q.qrule):
            gold=p.accept(t,fr['winner']['policy']);silver=p.accept(t,fr['winner']['silver_experimental']['0.99'])
        need(not (gold&~silver).any(),'silver not nested')
        return [('FULL5_OURO',t,gold),('FULL5_PRATA99_INCREMENTAL',t,silver&~gold),('FULL5_OURO_MAIS_PRATA99',t,silver)]
    return [(lab,t.assign(correct=t[lab+'_correct'].astype(bool)),t[lab+'_accepted'].to_numpy(bool)) for lab in ('V4K','V4L')]
def evaluate(a,t,fr,partial):
    rows=[];pcdt=[];ranking=[]
    # Separate reserve bucket and complementary cohort as well as pooled diagnostic.
    views=[('ALL','ALL',t)]+[('ALL',pt,v) for pt,v in t.groupby('partition')]
    views += [(z,'ALL',v) for z,v in t.groupby('scenario')]
    views += [(z,pt,v) for (z,pt),v in t.groupby(['scenario','partition'])]
    for z,pt,v in views:
        for lab,tt,mask in layers(a,v,fr):
            rows.append(dict(uf=a.uf,scenario=z,partition=pt,layer=lab,partial=partial,**diag(tt,mask)))
        if a.uf=='GO':
            kn=v.known.to_numpy(bool);ok=v.correct.to_numpy(bool);el=v.eligible.to_numpy(bool)
            ranking.append(dict(uf=a.uf,scenario=z,partition=pt,partial=partial,groups=len(v),known=int(kn.sum()),top_correct=int((kn&ok).sum()),top_eligible_correct=int((kn&ok&el).sum())))
        # Per-PCDT both pooled and temporal; membership not mutually exclusive.
        if pt!='ALL':continue
        for pc,sub in v.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
            if len(sub)<100:continue
            for lab,tt,mask in layers(a,sub,fr):
                pcdt.append(dict(uf=a.uf,scenario=z,partition=pt,pcdt=pc,layer=lab,partial=partial,**diag(tt,mask)))
    b.save_tsv(a.output/'metricas.tsv',rows);b.save_tsv(a.output/'pcdt.tsv',pcdt);b.save_tsv(a.output/'ranking.tsv',ranking)
    if not pcdt:(a.output/'pcdt.tsv').write_text('status\nNO_STRATUM_N100\n')
    return rows
def selftest():
    need(pcdt_membership(['I630','I630','INVALID'])==[o.CID_MAP['I630']],'membership')
    t=pd.DataFrame(dict(known=[True]*500+[False]*1000,correct=[True]*500+[False]*1000,unknown_reason=['KNOWN']*500+['NATURAL']*500+['MASKED']*500))
    zz=diag(t,np.array([True]*500+[False]*1000));need(not zz['strict_homologation'] and zz['precision']==1,'target-only semantics')
    r.selftest();log('SELFTEST_OK V4S: target-only diagnostic')
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--uf',choices=('GO','SP'));ap.add_argument('--output',type=Path)
    ap.add_argument('--known-cap',type=int,default=30000);ap.add_argument('--unknown-cap',type=int,default=40000);ap.add_argument('--max-groups',type=int,default=100000)
    ap.add_argument('--chunk',type=int,default=10000);ap.add_argument('--memory',default='20GB');ap.add_argument('--sql-threads',type=int,default=1);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--min-free-gib',type=float,default=22);ap.add_argument('--budget-min',type=int,default=480);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify()
    need(sha(r.__file__)==R_PIN and sha(q.__file__)==r.Q_MODULE and sha(p.__file__)==q.P_PIN and sha(o.__file__)==q.O_PIN and sha(n.__file__)==o.N_PIN and sha(m.__file__)==q.M_PIN and sha(g.__file__)==n.h.G_PIN and sha(f.__file__)==n.h.F_PIN,'code provenance')
    # Preserve original V4M mutable rule-mask guard from V4Q.
    old=e.rule_mask;e.rule_mask=lambda *ar,**kw:old(*ar,**kw).copy()
    if a.self_test:selftest();return
    need(a.uf and a.output and 1000<=a.max_groups<=250000 and 1000<=a.chunk<=10000 and 1<=a.ml_threads<=10 and a.sql_threads==1 and 10<=a.budget_min<=1440 and a.known_cap>0 and a.unknown_cap>0,'args')
    a.v4q=q.ROOT/'pid_v4q_go_20261224';a.v4qsp=q.ROOT/'pid_v4q_sp_20261224';a.v4r=q.ROOT/'pid_v4r_go_20261224';a.sp_pilot=q.ROOT/'pid_v4m_piloto_20261224';q.init(a)
    with contextlib.ExitStack() as stack:
        for pp in (a.v4n,a.v4o,a.v4p,a.v4q,a.v4qsp,a.v4r,a.v4g,a.v4h,a.v4j,a.v4k,a.v4l):q.lock(stack,pp)
        q.lock(stack,a.output,True)
        cfg=e.loadj(a.v3/'manifest.json')['config'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
        plans={z:dict(cfg['plans'][z+'_'+a.uf],split='TEST') for z in Z}
        if a.uf=='GO':
            qm,qs,fr,fsha=r.verify_frozen(a);a.frequency=qm['frequency'];a.cap=qm['cap'];a.recent=qm['recent']
            frozen=dict(q_manifest=fr['manifest'],frozen=fsha,q_status=sha(a.v4q/'status.json'));pol=idx=None
        else:pol,idx,frozen=verify_sp(a);fr=None
        sources=[b.checked(a.v2,x) for pl in plans.values() for ps in d.paths(a,pl) for x in ps];exp=exposure(a)
        fp=dict(code=sha(__file__),uf=a.uf,plans=plans,sources=sources,prior_targets=exp,frozen=frozen,chunk=a.chunk,known_cap=a.known_cap,unknown_cap=a.unknown_cap,max_groups=a.max_groups,
            evaluation='TARGET_ONLY_TEMPORAL_NOT_STRICT',mapping=o.MAPPING_SOURCE_SHA256)
        q.set_manifest(a,fp);status(a,'V4S_SAMPLING')
        inv=select(a,plans,exp);specs=inv['samples'];total=sum(z['groups'] for z in specs)
        if not total:status(a,'V4S_NO_NEW_TARGETS',planned=0,prior_targets=inv['prior_targets']);return
        held=a.p/'empty_exclusion.parquet';db=g.connect(a,a.output/'spill')
        try:
            if not held.exists():b.copy(db,held,'SELECT NULL::VARCHAR ref WHERE FALSE')
            need(scalar(db,'SELECT count(*) FROM '+b.pq([held]))==0,'empty historical-anchor exclusion')
        finally:db.close()
        if a.uf=='GO':sidecars_go(a);svd=None
        else:
            svd=m.load(a,'g','svd.joblib');dest=a.p/'svd.joblib'
            if not dest.exists():shutil.copyfile(m.model_path(a,'g','svd.joblib'),dest)
            need(sha(dest)==sha(m.model_path(a,'g','svd.joblib')),'SVD checksum')
        res=[];count=0;side={};stop=False
        for sp in specs:
            root=a.p/'blocks'/sp['name'];root.mkdir(exist_ok=True,parents=True,mode=0o700);out=root/'s_consolidated.joblib'
            rr=g.cached(a,out)
            if rr is None:
                if not r.mem_ok(a):stop=True;break
                if not (a.p/'opened.json').exists():e.atomic(a.p/'opened.json',dict(manifest=a.msha,opened_at=time.strftime('%Y-%m-%dT%H:%M:%S%z')))
                z=sp['scenario'];pl=plans[z];log('BLOCK_START',a.uf,sp['name'],sp['groups'])
                if z not in side:side[z]=n.sidecars(a,pl) if a.uf=='GO' else f.sidecars(a,pl)
                if a.uf=='GO':rr=r.score(a,sp,pl,held,side[z],fr)
                else:rr=score_sp(a,sp,pl,held,side[z],pol,svd,idx)
                rr=rr.copy();rr['scenario']=z;rr['partition']=sp['partition']
                need(len(rr)==sp['groups'] and rr.truth.is_unique and rr.unknown_reason.eq(sp['reason']).all(),'predeclared stratum mismatch')
                g.save(a,out,rr)
            res.append(rr);count+=len(rr);status(a,'V4S_RUNNING',planned=total,completed=count,planned_blocks=len(specs),completed_blocks=len(res));log('BLOCK_DONE',a.uf,sp['name'],count,'/',total)
        if not res:status(a,'V4S_BUDGET_STOP',planned=total,completed=0);return
        t=pd.concat(res,ignore_index=True);need(t.truth.is_unique and len(t)==count,'final group grain')
        b.verify(sources+exp+inv['artifacts']);rows=evaluate(a,t,fr,stop)
        status(a,'V4S_BUDGET_STOP' if stop else 'V4S_COMPLETE',planned=total,completed=count,prior_targets=inv['prior_targets'],
            pooled=[v for v in rows if v['scenario']=='ALL' and v['partition']=='ALL'],
            warning='Previously labelled target groups excluded; candidate exposure allowed. Not an independent person-level test. PCDT CID proxy, stratified precision and projected bounds diagnostic only. No production.')
        log('FINAL',a.output/'status.json')
if __name__=='__main__':main()
