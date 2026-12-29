#!/usr/bin/env python3
"""V5D.1: bounded SHAMAM profile aggregation and cached DEV gate audit.
Original V5D snapshots and classifiers retained; no independent TEST or PID.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='1'
import argparse,contextlib,gc,hashlib,json,math,shutil,tarfile,time,tempfile
from pathlib import Path
from types import SimpleNamespace
import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold
import suslabx_pid_v5d_shamam as d

b=d.b;v=d.v;t=b.t;need=d.need;log=d.log;sha=d.sha;q=d.q;pq=d.pq;read=d.read;atomic=d.atomic
# A V5D CountVectorizer checkpoint may refer to __main__.identity.
identity=d.identity
PIN='38b6516fa01b5a90e65446f46378044cd6d59359ff10adf6890640c532f6f3d8'
OUT=d.ROOT/'pid_v5d1_20261228'
POUT=Path('/var/tmp/erlen_v5d1_pipeta_ferre')
OLD_G=d.PIPE
ORIGINAL_GUARD=b.guard

def temperatures():
    cpu=[];nvme=[]
    for h in Path('/sys/class/hwmon').glob('hwmon*'):
        try:name=(h/'name').read_text().strip().lower()
        except OSError:continue
        for p in h.glob('temp*_input'):
            try:
                label=p.with_name(p.name.replace('_input','_label'))
                label=label.read_text().strip().lower() if label.exists() else ''
                val=float(p.read_text())/1000
                if not 0<val<150:continue
                if name in ('k10temp','zenpower','coretemp','cpu_thermal','acpitz') and (name!='k10temp' or label in ('tctl','tdie','')):
                    cpu.append(val)
                if name=='nvme' and label in ('composite',''):nvme.append(val)
            except (OSError,ValueError):pass
    return max(cpu,default=None),max(nvme,default=None)

def resources(host=None):
    host=host or os.uname().nodename.split('.')[0]
    avail=float(v.available());cpus=len(os.sched_getaffinity(0));load=os.getloadavg()[0]
    ct,nt=temperatures();p=host=='pipeta'
    stop=82 if p else 87;warm=73 if p else 78
    disk=shutil.disk_usage('/var/tmp').free/1024**3
    freecpu=max(1,math.floor(cpus-load))
    ml=min(4 if p else 8,cpus,freecpu)
    if ct is None or ct>=warm:ml=min(ml,2 if p else 4)
    if avail<15:ml=min(ml,2)
    if p:memory=min(12,max(6,int(avail-8)));rss=20
    else:memory=min(20,max(8,int(avail-7)));rss=24
    ready=avail>=(12 if p else 16) and disk>=120 and (ct is None or ct<stop) and (nt is None or nt<73) and freecpu>=2
    return dict(host=host,available_gib=round(avail,2),cpus=cpus,load1=round(load,2),cpu_c=ct,nvme_c=nt,
                nvme_free_gib=round(disk,2),ready=ready,ml_threads=max(1,ml),sql_threads=1,
                memory_gb=memory,max_rss_gib=rss,profile_shards=32 if avail>=20 else 64,
                cpu_stop_c=stop,nvme_stop_c=73,
                note='thermal limits are conservative job guardrails, not hardware specifications; no sensor means reduced threads')

def guard(a):
    ORIGINAL_GUARD(a)
    if getattr(a,'fixture',False):return
    now=time.monotonic()
    if now-getattr(a,'thermal_last',0)<20:return
    a.thermal_last=now
    ct,nt=temperatures();stop=82 if os.uname().nodename.split('.')[0]=='pipeta' else 87
    if (ct is not None and ct>=stop) or (nt is not None and nt>=73):
        log('THERMAL_STOP',ct,nt);raise b.Budget('thermal checkpoint stop')

def status(a,s,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=s,elapsed_minutes=round((time.monotonic()-a.start)/60,2),
        independent_test_required=True,test_consumed=False,production_assignments=0,
        scope='V5D1_EXPOSED_DEV_ONLY',**a.progress))

def profile_sql():
    # SQL expression is identical to V5D, except the bounded shard inputs.
    expr=d.ep_tokens()
    return f"""SELECT e.id,bit_or(e.sx) sx,max(e.blo) blo,min(e.bhi) bhi,min(e.m0) m0,max(e.m1) m1,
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
       FROM ep_part e LEFT JOIN native_part n USING(eid) GROUP BY e.id ORDER BY e.id"""

def make_profiles_sharded(a,db,folder,ep_sql,sidepaths,dest):
    """Identity partition, not episode partition: last-12, counts, transitions
    and token order identical. Checkpoint each complete shard on NVMe.
    Use a separate build directory; original monthly checkpoints untouched.
    """
    guard(a)
    S=int(a.profile_shards) if dest.name=='anchors.parquet' else min(4,int(a.profile_shards))
    # Stable fixed shard count on a resumed stage, independent of free RAM.
    parts=b.safe_dir(Path(folder)/('v5d1_parts_'+dest.stem))
    manifest=parts/'manifest.json'
    if manifest.exists():S=int(read(manifest)['shards'])
    need(S in (2,4,8,16,32,64,128),'invalid shard count')
    fp=dict(parent=PIN,revision=sha(__file__),shards=S,sql_hash=hashlib.sha256(ep_sql.encode()).hexdigest(),
            side=d.stlist(sidepaths),building=sha(folder/'building.json') if (folder/'building.json').exists() else 'fixture')
    d.bind(manifest,fp)
    outs=[parts/f'part_{i:03d}.parquet' for i in range(S)]
    completed=[v.done(p.with_suffix('.json'),dict(fp=fp,shard=i)) for i,p in enumerate(outs)]
    # V5D succeeded in these stages; OOM was final list aggregate.
    for name in ('episodes','ep','side_ep','ep_part','native_part'):
        db.execute('DROP TABLE IF EXISTS '+name).fetchall()
    expected_file=parts/'expected.json'
    if not all(completed):
        db.execute(f"""CREATE TEMP TABLE episodes AS SELECT *,count(*) OVER(PARTITION BY id) totalne
          FROM ({ep_sql}) QUALIFY row_number() OVER(PARTITION BY id ORDER BY m1 DESC,eid)<=12""").fetchall()
        n,nd,ni=db.execute('SELECT count(*),count(DISTINCT eid),count(DISTINCT id) FROM episodes').fetchall()[0]
        need(n==nd,'episode grain')
        d.bind(expected_file,dict(episodes=n,identities=ni))
        db.execute(f"""CREATE TEMP TABLE ep AS SELECT *,lag(m1) OVER w prev_m1,
            lag(last_mun) OVER w prev_mun,lag(last_cnes) OVER w prev_cnes,
            CAST(hash(id)%{S} AS INTEGER) shard
            FROM episodes WINDOW w AS (PARTITION BY id ORDER BY m0,m1,eid)""").fetchall()
        db.execute('DROP TABLE episodes').fetchall()
        if sidepaths:
            db.execute(f"""CREATE TEMP TABLE side_ep AS SELECT e.shard,e.eid,
               list_sort(list_distinct(flatten(list(s.tokens)))) tokens
               FROM ep e JOIN {pq(sidepaths)} s ON e.eid=s.eid AND s.m BETWEEN e.m0 AND e.m1 GROUP BY e.shard,e.eid""").fetchall()
        else:db.execute('CREATE TEMP TABLE side_ep(shard INTEGER,eid VARCHAR,tokens VARCHAR[])').fetchall()
        for i,p in enumerate(outs):
            guard(a)
            if completed[i]:
                log('PROFILE_SHARD_REUSE',dest.stem,i+1,S);continue
            log('PROFILE_SHARD_START',dest.stem,i+1,S)
            # Explicit materialization ensures join build and LIST aggregates
            # contain solely this shard, avoiding optimizer-dependent pushdown.
            db.execute(f'CREATE TEMP TABLE ep_part AS SELECT * FROM ep WHERE shard={i}').fetchall()
            db.execute(f'CREATE TEMP TABLE native_part AS SELECT eid,tokens FROM side_ep WHERE shard={i}').fetchall()
            expect=db.execute('SELECT count(DISTINCT id) FROM ep_part').fetchall()[0][0]
            v.copy(db,p,profile_sql())
            n,k=db.execute(f'SELECT count(*),count(DISTINCT id) FROM {pq([p])}').fetchall()[0]
            need(n==k==expect,'shard grain')
            v.checkpoint(p.with_suffix('.json'),dict(fp=fp,shard=i),[p])
            db.execute('DROP TABLE ep_part').fetchall();db.execute('DROP TABLE native_part').fetchall()
            log('PROFILE_SHARD_DONE',dest.stem,i+1,S,n)
            if not getattr(a,'fixture',False):
                status(a,'V5D1_PREPARING',stage='PROFILE_SHARDS',profile=dest.stem,shards_done=i+1,shards_planned=S)
        db.execute('DROP TABLE ep').fetchall();db.execute('DROP TABLE side_ep').fetchall()
    expect=read(expected_file)
    guard(a)
    # No global ORDER BY of the giant LIST column; all consumers explicitly
    # order by identifier before constructing aligned matrices.
    v.copy(db,dest,'SELECT * FROM '+pq(outs))
    n,k,bad,episodes=db.execute(f"""SELECT count(*),count(DISTINCT id),
       count(*) FILTER(WHERE NOT regexp_full_match(id,'[0-9a-f]{{64}}')),coalesce(sum(ne),0) FROM {pq([dest])}""").fetchall()[0]
    need(n==k==expect['identities'] and episodes==expect['episodes'] and not bad,'final profile grain/population')
    log('PROFILES_SHARDED',dest.name,n,episodes,S)
    return n

def prepare_sp(a):
    need(os.uname().nodename.split('.')[0]=='bureta','SP native preparation on bureta only')
    # Original prepare verifies month and building fingerprints using original
    # code hash. Only make_profiles is substituted, with exact SQL semantics.
    d.make_profiles=make_profiles_sharded
    a.code=PIN
    d.prepare(a,'SP','LONG')
    p=d.BUNDLE/'SP/LONG/bundle.json';z=read(p)
    audit=dict(method='identity_shards_same_v5d_sql',code=sha(__file__),parent=PIN)
    if 'profile_builder' in z:need(z['profile_builder']==audit,'profile builder revision')
    else:z['profile_builder']=audit;atomic(p,z)
    d.verify_bundle(p.parent,'SP','LONG')
    status(a,'V5D1_SP_PREPARED',stage='PREPARED',bundle_sha256=sha(p))

def top_data(D,p,ex,selected=None):
    top=d.top_table(D,p,ex);ep=D['ep'];n=len(D['t'])
    ix=np.flatnonzero(p>=0);o=ix[np.lexsort((D['ar'][ix],-p[ix],ep[ix]))];es=ep[o]
    lead=o[np.r_[True,es[1:]!=es[:-1]] if len(es) else np.zeros(0,bool)]
    g=ep[lead];has=np.zeros(n,bool);has[g]=True
    # No raw ID or labels in gate features. Retain only the original
    # representation features for the ablation, plus rank context.
    sel=d.features(D,ex) if selected is None else np.asarray(selected,dtype=int);xx=np.full((n,len(sel)),-1,np.float32);xx[g]=D['X'][np.ix_(lead,sel)]
    counts=np.bincount(ep[ix],minlength=n)
    top['X']=np.column_stack([xx,top['score'],top['margin'],top['gap'],counts,top['clinical'],top['dual'],top['pool']]).astype(np.float32)
    top['has']=has
    return top

def oracle(D):
    kn,na,ma=t.reasons(D['t']);nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    m=t.metrics_counts(nk,0,0,0,nk,nn,nm)
    return dict(known=nk,natural_unknown=nn,masked_unknown=nm,perfect_ppv_bound05=float(m['projected_ppv_l95_05']),
                perfect_gold_possible=bool(m['strict_math']),perfect_screen_possible=bool(m['dev_screen']))

def rank_diagnostics(D,top,uf,ex,phase):
    rows=[]
    for band in ('ALL',*b.BANDS):
        masks={'ALL':np.ones(len(D['t']),bool)}
        if band!='ALL':
            lo,hi=b.BANDS[band];masks['ALL']=(top['gap']>=lo)&(top['gap']<=hi)
        bm=masks['ALL']
        for rule,m in [('HAS_TOP',top['has']),('HARD',top['hard']),('SCORE_05',top['hard']&(top['score']>=.5)),
                       ('SCORE_08',top['hard']&(top['score']>=.8)),('SCORE_095',top['hard']&(top['score']>=.95)),
                       ('MARGIN_002',top['hard']&(top['margin']>=.02)),('MARGIN_010',top['hard']&(top['margin']>=.10))]:
            rows.append(dict(uf=uf,experiment=ex,phase=phase,band=band,rule=rule,**t.met(D['t'],m&bm,top['good'])))
    return rows

def gate_oof(a,G,top):
    n=len(G['t']);pr=np.full(n,-1.,float);folds=np.full(n,-1,int)
    known=G['t'].known.to_numpy(bool)
    for i,(tr,va) in enumerate(GroupKFold(5).split(np.zeros(n),groups=G['t'].truth)):
        guard(a);need(set(G['t'].truth.iloc[tr]).isdisjoint(G['t'].truth.iloc[va]),'fold overlap')
        folds[va]=i;tr=tr[top['hard'][tr]];va=va[top['hard'][va]]
        model=b.gate_fit(a,top['X'][tr],top['good'][tr],known[tr])
        if model is not None and len(va):
            with b.threadpool_limits(limits=a.ml_threads):pr[va]=model.predict_proba(top['X'][va])[:,1]
    ids=np.flatnonzero(top['hard']);model=b.gate_fit(a,top['X'][ids],top['good'][ids],known[ids])
    return pr,folds,model

def apply_meta(a,top,model):
    res=np.full(len(top['good']),-1.,float);ids=np.flatnonzero(top['hard'])
    if model is not None and len(ids):
        with b.threadpool_limits(limits=a.ml_threads):res[ids]=model.predict_proba(top['X'][ids])[:,1]
    return res

def grid(a,D,top,prob):
    # Same eligibility and numerical criteria as V5D. More score/margin
    # floors, and no assumed absolute scale for the learned gate.
    kn,na,ma=t.reasons(D['t']);nk,nn,nm=map(int,(kn.sum(),na.sum(),ma.sum()))
    y=np.column_stack((kn&top['good'],kn&~top['good'],na,ma)).astype(np.int64)
    ps={tier:{band:None for band in b.BANDS} for tier in d.TIERS};front=[]
    for band in b.BANDS:
        guard(a);bm=b.band_mask(top,band)&np.isfinite(prob)&(prob>=0)
        best={k:None for k in d.TIERS};bestkey={k:None for k in d.TIERS}
        fkey=None;fr=None;maxhard=int(bm.sum());gridpoints=0
        for rule in ('ALL','clinical','dual','pool'):
            seed=bm if rule=='ALL' else bm&top[rule]
            if seed.sum()<400:continue
            for s in (0.,.5,.8,.95,.99):
              for m in (0.,.005,.02,.05,.10,.30):
                ix=np.flatnonzero(seed&(top['score']>=s)&(top['margin']>=m))
                if len(ix)<400:continue
                ix=ix[np.argsort(-prob[ix],kind='stable')]
                end=np.r_[np.flatnonzero(prob[ix][1:]!=prob[ix][:-1]),len(ix)-1]
                end=end[end>=399]
                if not len(end):continue
                cnt=np.cumsum(y[ix],axis=0)[end];accept=cnt.sum(axis=1);prec=cnt[:,0]/accept
                gridpoints+=len(end)
                # Always retain best empirical frontier even below acceptance.
                j=int(np.lexsort((-accept,-prec))[0]);key=(float(prec[j]),int(cnt[j,0]))
                if fkey is None or key>fkey:
                    fkey=key;met0=t.metrics_counts(*cnt[j],nk,nn,nm)
                    fr=dict(rule=rule,score_floor=s,margin_floor=m,gate=float(prob[ix[end[j]]]),
                            **{k:x.item() for k,x in met0.items()})
                # Necessary condition for any inherited tier: precision>=.98
                # and at least 400 in each truth stratum. Evaluate all distinct
                # feasible cutoff values (not sampled quantiles).
                ok=(prec>=.98)&(min(nk,nn,nm)>=400)
                if not ok.any():continue
                ee=end[ok];cc=cnt[ok];met=t.metrics_counts(*cc.T,nk,nn,nm)
                for tier in d.TIERS:
                    if tier=='GOLD':qual=met['strict_math']
                    elif tier=='SCREEN':qual=met['dev_screen']
                    else:
                        cut=.99 if tier=='PRATA99' else .98
                        qual=(met['accepted']>=400)&(met['precision']>=cut)&(met['ci95_lower']>=cut)
                    jj=np.flatnonzero(qual)
                    if not len(jj):continue
                    j=int(jj[np.lexsort((-met['ci95_lower'][jj],-met['projected_ppv_l95_05'][jj],-met['correct'][jj]))[0]])
                    k0=(int(met['correct'][j]),float(met['projected_ppv_l95_05'][j]),float(met['ci95_lower'][j]))
                    if bestkey[tier] is None or k0>bestkey[tier]:
                        bestkey[tier]=k0;best[tier]=dict(band=band,rule=rule,score=s,margin=m,gate=float(prob[ix[ee[j]]]),tier=tier)
        for tier in d.TIERS:ps[tier][band]=best[tier]
        front.append(dict(band=band,hard=maxhard,gridpoints=gridpoints,frontier=fr))
    # Per-band satisfying policies may fail the pooled condition: refuse
    # the union if the original pooled criterion fails. No gate relaxation.
    for tier in d.TIERS:
        mask=np.zeros(len(D['t']),bool)
        for p in ps[tier].values():mask|=b.apply(top,prob,p)
        met=t.met(D['t'],mask,top['good'])
        ok=(met['strict_math'] if tier=='GOLD' else met['dev_screen'] if tier=='SCREEN' else
            met['accepted']>=400 and met['precision']>=(.99 if tier=='PRATA99' else .98) and met['ci95_lower']>=(.99 if tier=='PRATA99' else .98))
        if not ok:ps[tier]={band:None for band in b.BANDS}
    return ps,front

def priority(G,top,prob,ps):
    vals=[]
    for tier in d.TIERS:
        mask=np.zeros(len(G['t']),bool)
        for p in ps[tier].values():mask|=b.apply(top,prob,p)
        m=t.met(G['t'],mask,top['good']);vals.append(int(m['correct']))
    return vals

def frozen_input(a):
    lane=a.old_output/'LONG';priv=lane/'private';fp=read(lane/'manifest.json')
    bundle=d.BUNDLE/a.uf/'LONG';d.verify_bundle(bundle,a.uf,'LONG')
    need(fp['bundle']==sha(bundle/'bundle.json') and fp['code']==PIN and fp['uf']==a.uf and fp['lane']=='LONG','V5D cached manifest')
    need(fp['packages']==d.d5.versions(),'cached sklearn/duckdb environment mismatch')
    def load(n):
        z=b.load_file(priv/(n+'.joblib'),fp);need(z is not None,'missing V5D checkpoint '+n);return z
    return load,fp,priv

def audit(a):
    load,oldfp,oldpriv=frozen_input(a)
    # Bind new checkpoints to the original matrix/models plus this code.
    original=[p for p in oldpriv.glob('*.json') if p.name.endswith('_model.json') or p.stem in ('GATE_LONG','CAL_LONG')]
    fp=dict(code=sha(__file__),parent=PIN,old_manifest=oldfp,old_markers={p.name:sha(p) for p in original},uf=a.uf)
    d.bind(a.output/'manifest.json',fp)
    private=b.safe_dir(a.output/'private')
    G=load('GATE_LONG');need(G['t'].truth.is_unique,'GATE one representative/person')
    status(a,'V5D1_GATE_AUDIT',stage='GATE',uf=a.uf,oracle_gate=oracle(G),completed=0,planned=len(d.EXPS)*2)
    def model_for(ex):
        if ex=='SHAMAM_ENS':return {k:load(k+'_model') for k in ('SHAMAM_HGB','SHAMAM_RF','SHAMAM_ET')}
        return load(ex+'_model')
    records={};metrics=[];frontier=[];rdiag=[]
    for ex in d.EXPS:
        guard(a);stage=private/(ex+'_gate.joblib');rec=b.load_file(stage,fp)
        if rec is None:
            log('AUDIT_RANK',a.uf,ex)
            model=model_for(ex);p=d.predict_rank(a,G,ex,model);top=top_data(G,p,ex,None if isinstance(model,dict) else model[0]);del model,p;gc.collect()
            rdiag0=rank_diagnostics(G,top,a.uf,ex,'GATE_DEV')
            rec=dict(rank=rdiag0,variants={})
            for variant in ('DIRECT','META'):
                guard(a)
                if variant=='DIRECT':prob=top['score'];folds=None;meta=None
                else:prob,folds,meta=gate_oof(a,G,top)
                ps,fr=grid(a,G,top,prob)
                exp=ex+'__'+variant
                rows,_=b.evaluation(a.uf,exp,'GATE_DEV',G,top,prob,ps,folds)
                rec['variants'][variant]=dict(policies=ps,metrics=rows,frontier=fr,priority=priority(G,top,prob,ps),meta=meta)
                log('AUDIT_GATE_DONE',a.uf,exp,rec['variants'][variant]['priority'])
            b.checkpoint_file(stage,rec,fp);del top;gc.collect()
        rdiag.extend(rec['rank'])
        for variant,item in rec['variants'].items():
            name=ex+'__'+variant
            records[name]=dict(rank=ex,variant=variant,**item);metrics.extend(item['metrics'])
            for r in item['frontier']:
                f=r['frontier'] or {}
                frontier.append(dict(uf=a.uf,experiment=name,band=r['band'],hard=r['hard'],gridpoints=r['gridpoints'],
                     accepted=f.get('accepted',0),correct=f.get('correct',0),precision=f.get('precision',0),
                     ci95_lower=f.get('ci95_lower',0),recall=f.get('recall',0),projected_ppv_l95_05=f.get('projected_ppv_l95_05',0),
                     wrong_natural=f.get('wrong_natural',0),wrong_masked=f.get('wrong_masked',0),wrong_known=f.get('wrong_known',0),
                     rule=f.get('rule',''),score_floor=f.get('score_floor',''),margin_floor=f.get('margin_floor',''),gate=f.get('gate','')))
        v.save_tsv(a.output/'rank_diagnostico.tsv',rdiag);v.save_tsv(a.output/'fronteiras.tsv',frontier);v.save_tsv(a.output/'metricas_gate.tsv',metrics)
        rank=[dict(uf=a.uf,experiment=k,gold_correct=z['priority'][0],screen_correct=z['priority'][1],prata99_correct=z['priority'][2],prata98_correct=z['priority'][3]) for k,z in records.items()]
        v.save_tsv(a.output/'ranking.tsv',rank)
        status(a,'V5D1_GATE_AUDIT',completed=len(records),last_experiment=ex)
    diag_prec={k:max((r['precision'] for r in frontier if r['experiment']==k and r['accepted']>=400),default=0) for k in records}
    order=sorted(records,key=lambda k:(records[k]['priority'],diag_prec[k]),reverse=True)
    # Freeze once, before loading CAL. No winner declared when all gates fail.
    winner=order[0] if records[order[0]]['priority'][0]>0 or records[order[0]]['priority'][1]>0 else None
    chosen=list(dict.fromkeys([order[0],'BASE_HGB__DIRECT','SHAMAM_HGB__DIRECT',order[1]]))
    frozen=dict(winner=winner,diagnostic_leader=order[0],comparators=chosen,
                selection='GATE_ONLY; strict GOLD/SCREEN, exploratory Prata then frontier',policies={k:records[k]['policies'] for k in chosen})
    d.bind(a.output/'freeze_dev.json',frozen)
    del G;gc.collect()
    A=load('CAL_LONG');need(A['t'].truth.is_unique,'CAL one representative/person')
    status(a,'V5D1_CAL_AUDIT',stage='CAL',oracle_cal=oracle(A),winner=winner,diagnostic_leader=order[0])
    metrics=[];pc=[];sels=[];calrank=[]
    for name in chosen:
        guard(a);rr=records[name];ex=rr['rank'];model=model_for(ex);p=d.predict_rank(a,A,ex,model);top=top_data(A,p,ex,None if isinstance(model,dict) else model[0]);del model,p
        prob=top['score'] if rr['variant']=='DIRECT' else apply_meta(a,top,rr['meta'])
        r,p=b.evaluation(a.uf,name,'CAL_DEV',A,top,prob,rr['policies']);metrics.extend(r);pc.extend(p)
        # Pooled CAL metrics rechecked; no post-hoc calibration.
        calrank.extend(rank_diagnostics(A,top,a.uf,name,'CAL_DEV'))
        for tier,ps in rr['policies'].items():
            for band,p in ps.items():sels.append(dict(uf=a.uf,experiment=name,tier=tier,band=band,policy=json.dumps(p,sort_keys=True)))
        v.save_tsv(a.output/'metricas.tsv',metrics);v.save_tsv(a.output/'pcdt.tsv',pc)
        v.save_tsv(a.output/'seletores.tsv',sels);v.save_tsv(a.output/'rank_cal.tsv',calrank)
        log('AUDIT_CAL_DONE',a.uf,name)
        del top,prob;gc.collect()
    status(a,'V5D1_COMPLETE',stage='COMPLETE',winner=winner,diagnostic_leader=order[0],comparators=chosen,
           metrics=[r for r in metrics if r['scenario']=='ALL' and r['band']=='UNION'],
           note='CAL previously exposed in V5D; never independent homologation. No production links.')

def pack(a):
    # Explicit aggregate-only archive; include original SP worker exports,
    # if available, but never private checkpoints or individual trajectories.
    files=[]
    for name in ('status.json','ranking.tsv','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv',
                 'rank_diagnostico.tsv','rank_cal.tsv','fronteiras.tsv','freeze_dev.json','resources.json'):
        p=a.output/name
        if p.is_file() and p.stat().st_size<=10*1024**2:files.append((p,name))
    for name in ('status.json',):
        p=a.old_output/name
        if p.is_file() and p.stat().st_size<=10*1024**2:files.append((p,'V5D/'+name))
    for name in ('representacoes.tsv','ranking.tsv','metricas_gate.tsv','metricas.tsv','pcdt.tsv','seletores.tsv','folds.tsv',
                 *(z+'_candidatos.tsv' for z in d.SCENARIOS['LONG'])):
        p=a.old_output/'LONG'/name
        if p.is_file() and p.stat().st_size<=10*1024**2:files.append((p,'V5D/LONG/'+name))
    for name in ('amostragem.tsv','campos_nativos.tsv'):
        p=d.BUNDLE/a.uf/'LONG'/name
        if p.is_file() and p.stat().st_size<=10*1024**2:files.append((p,'bundle/LONG/'+name))
    need(files,'no aggregate output')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for p,n in files:tar.add(p,arcname=n,recursive=False)
    os.replace(tmp,a.archive);log('PACK_V5D1',a.archive,len(files))

def sql_selftest(a):
    # Exact equivalence testing including repeated tokens, overlapping
    # lists, missing values, 13+ episodes, transitions, native additions.
    import duckdb
    with tempfile.TemporaryDirectory() as td:
        f=Path(td);db=duckdb.connect()
        a.fixture=True;a.cache=f;a.profile_shards=4
        try:
            db.execute("""CREATE TABLE source AS SELECT sha256(CAST(i%19 AS VARCHAR)) id,sha256('evt'||i::VARCHAR) eid,
              1::INTEGER sx,600::INTEGER blo,603::INTEGER bhi,700+i::INTEGER m0,700+i::INTEGER m1,
              CASE WHEN i%2=0 THEN 'A' ELSE 'B' END first_mun,'B' last_mun,'C' first_cnes,'D' last_cnes,
              CASE WHEN i%5=0 THEN NULL ELSE 70+i%5 END peso,160 altura,10.0 qty,
              ['M01','M02']::VARCHAR[] cids,['D01']::VARCHAR[] meds,['A','B']::VARCHAR[] muns,
              ['C','D']::VARCHAR[] cneses,['1']::VARCHAR[] rac,['G']::VARCHAR[] gest,[]::VARCHAR[] flows,
              ['R']::VARCHAR[] regimens,['D']::VARCHAR[] dose_patterns,
              2 nm,1 regimen_changes,1 ap_start_obs,0 ap_end_obs,12 amin,15 amax
              FROM range(300) t(i)""").fetchall()
            v.copy(db,f/'native.parquet',"SELECT eid,m0 m,['DEM|foo=1','CLI|bar=2']::VARCHAR[] tokens FROM source WHERE m0%2=0")
            d.make_profiles(a,db,f,'SELECT * FROM source',[f/'native.parquet'],f/'old.parquet')
            make_profiles_sharded(a,db,f,'SELECT * FROM source',[f/'native.parquet'],f/'anchors.parquet')
            l=pq([f/'old.parquet']);r=pq([f/'anchors.parquet'])
            n=db.execute(f'SELECT count(*) FROM ((SELECT * FROM {l} EXCEPT ALL SELECT * FROM {r}) UNION ALL (SELECT * FROM {r} EXCEPT ALL SELECT * FROM {l}))').fetchall()[0][0]
            need(n==0,'shard profile equivalence')
            make_profiles_sharded(a,db,f,'SELECT * FROM source',[f/'native.parquet'],f/'anchors.parquet')
        finally:db.close()
    log('SELFTEST_SHARDS_EXACT_OK')

def numeric_selftest(a):
    a.fixture=True;n=12000
    # A perfectly separated population with enough unknowns for SCREEN,
    # but insufficient sample for strict projected bound.
    known=np.arange(n)<5513;reason=np.where(known,'KNOWN',np.where(np.arange(n)<10620,'NATURAL','MASKED'))
    tt=pd.DataFrame(dict(known=known,unknown_reason=reason,truth=[str(i) for i in range(n)],scenario='GATE_LONG'))
    score=np.where(known,.97,.2);top=dict(score=score,margin=np.where(known,.4,.1),gap=np.full(n,20),
        hard=np.ones(n,bool),good=known,clinical=known,dual=known,pool=known,has=np.ones(n,bool))
    G={'t':tt};ps,fr=grid(a,G,top,score)
    need(not oracle(G)['perfect_gold_possible'],'expected insufficient sample')
    need(ps['SCREEN']['LONG'] is not None and all(x is None for x in ps['GOLD'].values()),'strict versus screen cut')
    need(abs(oracle(G)['perfect_ppv_bound05']-.942436336570928)<1e-10,'GO oracle')
    # Positive control: never promote an empirical high-precision cutoff
    # with one false unknown in the screened mask.
    top['score'][5513]=.99;top['margin'][5513]=.5;top['clinical'][:]=False;top['dual'][:]=False;top['pool'][:]=False
    ps,fr=grid(a,G,top,top['score'])
    need(all(x is None for x in ps['SCREEN'].values()),'unknown screen rejection')
    log('SELFTEST_GATE_OK')

def main():
    os.umask(0o077)
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('resources','self-test','prepare-sp','worker-sp','audit','pack'))
    p.add_argument('--uf',choices=('GO','SP'),default='SP');p.add_argument('--output',type=Path);p.add_argument('--old-output',type=Path)
    p.add_argument('--archive',type=Path);p.add_argument('--cache',type=Path)
    p.add_argument('--budget-min',type=int,default=240);p.add_argument('--memory',default='16GB')
    p.add_argument('--ml-threads',type=int,default=4);p.add_argument('--sql-threads',type=int,default=1)
    p.add_argument('--profile-shards',type=int,default=32);p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-rss-gib',type=int,default=24)
    p.add_argument('--max-cache-gib',type=int,default=160)
    a=p.parse_args();a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={};a.code=PIN
    a.caps=dict(FIT=12000,GATE=12000,CAL=18000);a.k=32;a.max_neg=300000
    if a.mode=='resources':print(json.dumps(resources(),sort_keys=True));return
    need(sha(d.__file__)==PIN and sha(b.__file__)==d.PIN_B and sha(d.d5.__file__)==d.PIN_D,'pinned V5D/V5B code')
    if a.mode=='self-test':
        numeric_selftest(a);sql_selftest(a);return
    a.old_output=Path(a.old_output or (d.OUT/'SP' if a.uf=='SP' else OLD_G))
    a.output=b.safe_dir(a.output or (OUT/a.uf if os.uname().nodename.split('.')[0]=='bureta' else POUT/a.uf))
    a.cache=b.safe_dir(a.cache or Path('/var/tmp')/('erlen_v5d1_cache_'+str(os.getuid())+'_'+a.uf))
    if a.mode=='pack':need(a.archive is not None,'archive');pack(a);return
    b.guard=guard
    with contextlib.ExitStack() as stack:
        d.d5.lock(stack,a.output,True)
        atomic(a.output/'resources.json',resources())
        try:
            status(a,'V5D1_RUNNING',uf=a.uf,stage=a.mode)
            if a.mode=='prepare-sp':
                need(a.uf=='SP','SP only');d.d5.lock(stack,b.safe_dir(d.BUNDLE/'SP'),True);prepare_sp(a)
            elif a.mode=='worker-sp':
                need(a.uf=='SP','SP only')
                # V5D training math unchanged, separate status/provenance.
                out=a.output;a.old_output=b.safe_dir(a.old_output);d.d5.lock(stack,a.old_output,True)
                a.output=a.old_output
                try:d.worker(a,'SP','LONG')
                finally:a.output=out;a.progress={}
                status(a,'V5D1_SP_WORKER_DONE',stage='SP_ORIGINAL_WORKER',uf=a.uf)
            else:
                need(a.old_output.is_dir(),'missing original V5D output');d.d5.lock(stack,a.old_output,False);audit(a)
        except (b.Budget,KeyboardInterrupt) as e:
            status(a,'V5D1_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:
            status(a,'V5D1_FAILED',error_type=type(e).__name__);raise

if __name__=='__main__':main()
