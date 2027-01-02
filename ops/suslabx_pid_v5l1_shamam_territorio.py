#!/usr/bin/env python3
"""V5L.1: paired ablation of demographic SHAMAM features, frozen DEV candidates.
Reference population is POPSVS 2000–2026; no production, no independent TEST.
RAW/SVD refer to descriptors conditional on the SAME old retrieval union.
FIT rankers and demographic vocabularies; GATE five grouped folds; frozen CAL.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse, gc, json, re, time, tarfile, unicodedata, fcntl, hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import numpy as np
import pandas as pd
import duckdb
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier, ExtraTreesClassifier
from threadpoolctl import threadpool_limits
import suslabx_pid_v5d1_retomada as h

d=h.d; b=h.b; t=h.t; v=h.v
need=h.need; sha=h.sha; read=h.read; atomic=h.atomic; log=h.log; q=h.q; pq=h.pq
identity=d.identity
EDITION='POPSVS-candidata-20270102'
POP=Path('/var/tmp/erlen_v5l_popsvs_20270102')
SCOPE='V5L1_EXPOSED_DEV_FROZEN_CANDIDATES'
TIERS=d.TIERS
PIN_D='38b6516fa01b5a90e65446f46378044cd6d59359ff10adf6890640c532f6f3d8'
PIN_H='bd4177750c47869a0f0a493ef226bfafa980ce6a95d407c8caa4d014517d950f'
# 6 HGB (population-only and population+frequency ablation), 8 forests, 4 ensembles.
PLAN=[(x,y,'HGB') for x in ('CTRL','POP','FREQ') for y in ('RAW','SVD')]
PLAN += [(x,y,m) for m in ('RF','ET','ENS') for x in ('CTRL','FREQ') for y in ('RAW','SVD')]
POPNAMES=('LOG_MUN','LOG_SEXAGE','LOG_AGE_SHARE','MUN_OK','DEMO_OK','AGE_WIDTH',
          'LOG_MUN_RARITY','LOG_SEXAGE_RARITY','AGE_MID','AGE_MISSING')
FREQNAMES=('LOG_REF_MUN','LOG_REF_CELL','RARITY_MUN','RARITY_CELL','REF_MUN_VALID','REF_CELL_VALID')
SEXC=('sexo','co_sexo','sg_sexo','no_sexo','tp_sexo','cd_sexo','sexo_id','id_sexo','sex')
AGEC=('idade','nu_idade','idade_anos','idade_em_anos','co_idade','cd_idade','idade_id','age',
      'faixa_etaria','no_faixa_etaria','ds_faixa_etaria','faixa_idade','co_faixa_etaria')
def guard(a): h.guard(a)
def safe(path):
    return b.safe_dir(path)
def status(a,s,**kw):
    a.progress.update(kw)
    atomic(a.output/'status.json',dict(status=s,uf=a.uf,scope=SCOPE,algorithm_version="V5L.1",population_edition=EDITION,
        elapsed_minutes=round((time.monotonic()-a.start)/60,2),production_assignments=0,
        test_consumed=False,independent_test_required=True,**a.progress))
def write(p,rows):
    v.save_tsv(p,rows)
def ident(s):return '"'+s.replace('"','""')+'"'
def norm(s):
    return ' '.join(unicodedata.normalize('NFKD',str(s)).encode('ascii','ignore').decode().lower().strip().split())
def pick(cols,explicit,choices):
    if explicit:
        need(explicit in cols,'specified demographic column missing: '+explicit);return explicit
    lookup={x.lower():x for x in cols}
    found=[lookup[x] for x in choices if x in lookup]
    need(bool(found),'demographic column not recognized; columns: '+','.join(cols))
    return found[0]
def sex_number(x,mapping=None):
    s=norm(x)
    if mapping is not None and s in mapping:return mapping[s]
    if s in ('m','masculino','male','homem','homens','masc'):return 1
    if s in ('f','feminino','female','mulher','mulheres','fem'):return 2
    return None
def age_interval(x):
    s=norm(str(x).replace('–','-').replace('—','-'))
    if s in ('menor de 1','menor de 1 ano','menos de 1 ano','<1','< 1','0 ano','0 anos'):return 0,0
    m=re.fullmatch(r'(\d{1,3})(?:\s*anos?)?',s)
    if m:
        n=int(m[1]);return (n,n) if n<=130 else None
    m=re.fullmatch(r'(\d{1,3})\s*(?:-|a|ate)\s*(\d{1,3})(?:\s*anos?)?',s)
    if m:
        lo,hi=map(int,m.groups());return (lo,hi) if 0<=lo<=hi<=130 else None
    m=re.fullmatch(r'(\d{1,3})(?:\s*anos?)?\s*(?:\+|e mais|ou mais|e acima|ou acima)',s)
    if m and int(m[1])<=130:return int(m[1]),130
    return None
def domain_mapping(sex,ages,agecol,male,female,popsvs=False):
    sv=[str(x) for x in sex if x is not None];av=[str(x) for x in ages if x is not None]
    need(len(sv)==len(sex) and len(av)==len(ages),'null demographic codes')
    explicit={norm(x):1 for x in male.split(',') if x} if male else {}
    for x in female.split(',') if female else []:
        need(norm(x) not in explicit,'overlap male/female mapping');explicit[norm(x)]=2
    # Numeric codes are accepted ONLY for the conventional 1=M,2=F pair.
    # Record assumption in the manifest; --male/--female override it.
    conventional=not explicit and {norm(x) for x in sv}=={'1','2'}
    if conventional:explicit={'1':1,'2':2}
    sm=[(s,sex_number(s,explicit)) for s in sv]
    need(all(val in (1,2) for _,val in sm) and {val for _,val in sm}=={1,2},'ambiguous sex domain; specify --sex-col --male --female: '+str(sv))
    ages2=[(s,age_interval(s)) for s in av]
    need(all(k is not None for _,k in ages2),'age domain not understood: '+str(av[:30]))
    # Protect against treating numbered age-group codes as years of age.
    numeric=all(k[0]==k[1] for _,k in ages2)
    if numeric:
        need(min(k[0] for _,k in ages2)==0 and max(k[1] for _,k in ages2)>=80
             and 'faixa' not in agecol.lower(),'numeric age codes are not certified ages: '+agecol)
    # POPSVS ages 000–079 are individual ages; 080 is the open-ended 80+ bin.
    # Apply only to this edition and its exact observed 81-value domain.
    # 130 is the maximum supported age in profile_keys, not a population cap.
    if popsvs and numeric and sorted(k[0] for _,k in ages2)==list(range(81)):
        ages2=[(s,(80,130) if k==(80,80) else k) for s,k in ages2]
    bins=sorted(set(k for _,k in ages2));need(len(bins)==len(ages2),'duplicate age categories')
    need(bins[0][0]==0 and all(x[1]+1==y[0] for x,y in zip(bins,bins[1:])),'overlapping or gapped age bins')
    return sm,[(s,*k) for s,k in ages2],conventional
def demography(a,db):
    st=read(a.pop/'status.json')
    need(st['status']=='POP_COMPLETE' and st['edition']==EDITION and st['mode']=='LOCAL'
         and st['start']==2000 and st['end']==2026 and st['proxy_2026'] is False
         and st['national_totals_verified'] is True,'population reference not complete')
    annual=a.pop/'populacao_municipal.parquet'
    need(sha(annual)==st['total_sha256'],'population totals digest')
    db.execute(f'CREATE TEMP VIEW munpop AS SELECT * FROM {pq([annual])}').fetchall()
    # Bind to all exact source bytes, avoid accidental edition mixing.
    meta=st['entries'];need([e['year'] for e in meta]==list(range(2000,2027)),'population coverage')
    rows=[];parts=[]
    for e in meta:
        guard(a);year=e['year'];p=a.pop/'raw'/f'{year}.parquet'
        need(sha(p)==e['sha256'],'population raw checksum')
        src=pq([p]);cols=[r[0] for r in db.execute('DESCRIBE SELECT * FROM '+src).fetchall()]
        sc=pick(cols,a.sex_col,SEXC);ac=pick(cols,a.age_col,AGEC)
        sex=[r[0] for r in db.execute(f'SELECT DISTINCT CAST({ident(sc)} AS VARCHAR) FROM {src}').fetchall()]
        ages=[r[0] for r in db.execute(f'SELECT DISTINCT CAST({ident(ac)} AS VARCHAR) FROM {src}').fetchall()]
        sm,am,conventional=domain_mapping(sex,ages,ac,a.male,a.female,popsvs=True)
        # Map categories by exact source values, not by guessed factor order.
        db.register('sexmap',pd.DataFrame(sm,columns=['scode','sx']))
        db.register('agemap',pd.DataFrame(am,columns=['acode','alo','ahi']))
        dst=a.private/f'population_{year}.parquet';mark=dst.with_suffix('.json')
        fp=dict(code=sha(__file__),raw=e['sha256'],year=year,sex_col=sc,age_col=ac,sexmap=sorted(sm),agemap=sorted(am))
        fp=json.loads(json.dumps(fp,sort_keys=True))
        try:
            if mark.exists():
                z=read(mark);need(z['fingerprint']==fp and sha(dst)==z['sha256'],'population normalized cache')
            else:
                v.copy(db,dst,f"""SELECT left(trim(co_municipio::VARCHAR),6) mun,{year}::INTEGER yr,
                    s.sx::TINYINT sx,g.alo::SMALLINT alo,g.ahi::SMALLINT ahi,
                    sum(populacao::BIGINT)::BIGINT pop
                    FROM {src} p JOIN sexmap s ON p.{ident(sc)}::VARCHAR=s.scode
                    JOIN agemap g ON p.{ident(ac)}::VARCHAR=g.acode GROUP BY ALL""")
                got=db.execute(f'SELECT sum(pop) FROM {pq([dst])}').fetchall()[0][0]
                need(got==e['total'],'age/sex detail changes national total')
                atomic(mark,dict(fingerprint=fp,sha256=sha(dst)))
        finally:
            db.unregister('sexmap');db.unregister('agemap')
        # Recheck municipal as well as national conservation.
        bad=db.execute(f"""WITH a AS (SELECT mun,sum(pop) n FROM {pq([dst])} GROUP BY 1),
            b AS (SELECT co_ibge mun,qt_populacao n FROM munpop WHERE ano={year})
            SELECT count(*) FROM a FULL JOIN b USING(mun) WHERE a.n IS DISTINCT FROM b.n""").fetchall()[0][0]
        need(bad==0,'municipal sex/age conservation: '+str(year))
        parts.append(dst)
        rows.append(dict(ano=year,sexo_col=sc,idade_col=ac,sexo_map=json.dumps(sorted(sm)),
             sexo_1_2_assumido=conventional,idade_bins=len(am),idade_max=max(z[2] for z in am),
             idade_080_80mais=any(z[1:]==(80,130) for z in am),municipios=e['municipalities'],
             populacao=e['total'],divergencias=bad))
        write(a.output/'populacao_cq.tsv',rows);log('POP_DEMOGRAPHY_OK',year,sc,ac)
    db.execute(f'CREATE TEMP VIEW demopop AS SELECT * FROM {pq(parts)}').fetchall()
    db.execute('CREATE TEMP TABLE national AS SELECT ano,sum(qt_populacao)::DOUBLE N FROM munpop GROUP BY 1').fetchall()
def profile_keys(df,side):
    # V2 month index = year*12 + month-1; sex 1=M,2=F; birth is interval.
    mo=pd.to_numeric(df['m1' if side=='last' else 'm0'],errors='coerce').to_numpy(dtype=float,na_value=np.nan)
    blo=pd.to_numeric(df.blo,errors='coerce').to_numpy(dtype=float,na_value=np.nan);bhi=pd.to_numeric(df.bhi,errors='coerce').to_numpy(dtype=float,na_value=np.nan)
    sx=pd.to_numeric(df.sx,errors='coerce').fillna(0).to_numpy(int)
    valid=np.isfinite(mo)&np.isfinite(blo)&np.isfinite(bhi)&(blo<=bhi+1)&np.isin(sx,[1,2])
    lo=np.where(valid,np.floor((mo-np.maximum(blo,bhi))/12),-1)
    hi=np.where(valid,np.floor((mo-np.minimum(blo,bhi))/12),-1)
    # Age interval is conservative; never infer an exact birthdate.
    valid &= (lo>=0)&(hi<=130)&(hi-lo<=10)
    birth=np.where(valid,np.floor((blo+bhi)/120)*5,-1)
    mun=df['last_mun' if side=='last' else 'first_mun'].astype('string').str.strip()
    mun=mun.where(mun.str.fullmatch(r'[0-9]{6,7}').fillna(False),'').str[:6].fillna('')
    yr=np.where(np.isfinite(mo),np.floor(mo/12),-1).astype(int)
    return pd.DataFrame(dict(mun=mun.to_numpy(str),yr=yr,sx=np.where(valid,sx,0),
        lo=np.where(valid,lo,-1).astype(int),hi=np.where(valid,hi,-1).astype(int),
        birth=birth.astype(int)))
def populations(db,K):
    # Deduplicate lookup tuples before range join. If age bands overlap the
    # inferred interval, count the whole bands; no invented within-band shares.
    key=['mun','yr','sx','lo','hi'];U=K[key].drop_duplicates().reset_index(drop=True)
    U['ix']=np.arange(len(U),dtype=np.int64);db.register('lookups',U)
    try:
        R=db.execute("""WITH x AS (
            SELECT q.ix,sum(p.pop)::DOUBLE demo,
                sum(greatest(0,least(p.ahi,q.hi)-greatest(p.alo,q.lo)+1)) covered
            FROM lookups q JOIN demopop p ON p.mun=q.mun AND p.yr=q.yr AND p.sx=q.sx
            AND p.alo<=q.hi AND p.ahi>=q.lo AND q.lo>=0
            GROUP BY q.ix)
            SELECT q.ix,a.qt_populacao::DOUBLE pop,
                   CASE WHEN x.covered=q.hi-q.lo+1 THEN x.demo END demo,n.N nat
            FROM lookups q LEFT JOIN x USING(ix)
            LEFT JOIN munpop a ON a.co_ibge=q.mun AND a.ano=q.yr
            LEFT JOIN national n ON n.ano=q.yr ORDER BY q.ix""").fetchdf()
    finally:db.unregister('lookups')
    need(len(R)==len(U),'lookup grain')
    W=K[key].assign(_row=np.arange(len(K))).merge(U.merge(R,on='ix',validate='one_to_one'),on=key,how='left',validate='many_to_one',sort=False).sort_values('_row')
    need(len(W)==len(K),'population join expanded')
    return W[['pop','demo','nat']].to_numpy(dtype=float,na_value=np.nan)
def frequency(K,ref):
    # All searchable historic anchors, once each, after the scenario mask.
    R=ref.loc[ref.mun.ne('')];Rm=R.groupby('mun',sort=False).size()
    C=R.loc[(R.sx>0)&(R.birth>=0)]
    rc=C.groupby(['mun','sx','birth'],sort=False).size()
    cd=C.groupby(['sx','birth'],sort=False).size()
    nmun=K.mun.map(Rm).fillna(0).to_numpy(dtype=float,na_value=np.nan)
    kc=pd.MultiIndex.from_frame(K[['mun','sx','birth']]);ks=pd.MultiIndex.from_frame(K[['sx','birth']])
    ncell=rc.reindex(kc,fill_value=0).to_numpy(dtype=float,na_value=np.nan)
    denom=cd.reindex(ks,fill_value=0).to_numpy(dtype=float,na_value=np.nan)
    gm=K.mun.ne('').to_numpy();gd=gm&(K.sx.to_numpy()>0)&(K.birth.to_numpy()>=0)&(denom>0)
    # Smoothed relative frequency, conditional on the observed reference.
    # Not an individual probability; no raw municipality code in X.
    rar_m=-np.log2((nmun+1)/(len(R)+max(1,len(Rm)))) if len(R) else np.zeros(len(K))
    rar_c=-np.log2((ncell+1)/(denom+max(1,len(Rm))))
    F=np.column_stack((np.where(gm,np.log1p(nmun),-1),np.where(gd,np.log1p(ncell),-1),
        np.where(gm,rar_m,-1),np.where(gd,rar_c,-1),gm,gd)).astype(np.float32)
    return F
def context(db,K,ref):
    P=populations(db,K);pop,demo,nat=P.T
    mok=np.isfinite(pop)&(pop>0);dok=mok&np.isfinite(demo)&(demo>=0)&(demo<=pop)
    nm=mok&np.isfinite(nat)&(nat>=pop)&(nat>0)
    nd=dok&nm
    lg=lambda x:np.log1p(np.maximum(0,np.nan_to_num(x,nan=0.)))
    ageok=K.lo.to_numpy()>=0
    X=np.column_stack((np.where(mok,lg(pop),-1),np.where(dok,lg(demo),-1),
       np.where(dok,lg(demo)-lg(pop),-1),mok,dok,
       np.where(ageok,K.hi-K.lo+1,-1),np.where(nm,(lg(nat)-lg(pop))/np.log(2),-1),
       np.where(nd,(lg(nat)-lg(demo))/np.log(2),-1),
       np.where(ageok,(K.hi+K.lo)/2,-1),~ageok)).astype(np.float32)
    return dict(X=X,F=frequency(K,ref),pop=pop,demo=demo,mun=K.mun.to_numpy(str),sx=K.sx.to_numpy(int))
def tokens(C,frequency=False):
    # Dummies/bins deliberately contain no geographic codes, individual IDs,
    # CNS or labels. Missingness is a separate state.
    for x,f,sx in zip(C['X'],C['F'],C['sx']):
        pm=int(np.floor(x[0]/np.log(2))) if x[3] else -1
        pa=int(np.floor(x[1]/np.log(2))) if x[4] else -1
        age=int(x[8]//5)*5 if x[8]>=0 else -1
        pp=['P='+str(pm),'A='+str(pa),'AGE='+str(age),'SEX='+str(sx),
            f'PA_SEX_AGE={pa}:{sx}:{age}',f'P_SEX={pm}:{sx}',f'P_AGE={pm}:{age}',
            'AGE_WIDTH='+str(int(x[5]))]
        if frequency:
            rm=int(np.floor(f[0]/np.log(2))) if f[4] else -1
            rc=int(np.floor(f[1]/np.log(2))) if f[5] else -1
            pp += [f'RM={rm}',f'RC={rc}',f'PM_RM={pm}:{rm}',f'PA_RC={pa}:{rc}',
                   f'RC_AGE={rc}:{age}',f'RC_SEX={rc}:{sx}']
        yield pp
def make_rep(a,T):
    reps={}
    for tag,withf in [('POP',False),('FREQ',True)]:
        guard(a)
        with threadpool_limits(limits=a.ml_threads):r=d.train_repr(tokens(T,withf),32,20000)
        need(r is not None,'too few demographic categories for SVD')
        reps[tag]=r
    return reps
def pair_add(a,A,T,ia,it,reps,pool):
    ns=[];xs=[]
    def add(name,x):
        ns.append(name);xs.append(np.nan_to_num(np.asarray(x,np.float32),nan=-1,posinf=-1,neginf=-1))
    for prefix,k,names in [('POP','X',POPNAMES),('FREQ','F',FREQNAMES)]:
        aa=A[k][ia];tt=T[k][it]
        for j,n in enumerate(names):
            add(prefix+'_A_'+n,aa[:,j]);add(prefix+'_T_'+n,tt[:,j])
            ok=(aa[:,j]>=0)&(tt[:,j]>=0)
            if n=='LOG_AGE_SHARE':ok=(aa[:,4]>0)&(tt[:,4]>0)
            add(prefix+'_DELTA_'+n,np.where(ok,np.abs(aa[:,j]-tt[:,j]),-1))
    am=A['mun'][ia];tm=T['mun'][it];both=(am!='')&(tm!='');match=both&(am==tm)
    add('POP_MUN_SAME',match);add('POP_MUN_BOTH',both)
    add('POP_MATCH_MUN_RARITY',np.where(match,T['X'][it,6],-1))
    add('POP_MATCH_SEXAGE_RARITY',np.where(match,T['X'][it,7],-1))
    add('FREQ_MATCH_RARITY',np.where(match,T['F'][it,3],-1))
    add('POP_SHORTLIST_REL',np.where(T['X'][it,4]>0,np.log1p(pool[it])-T['X'][it,1],-1))
    add('FREQ_SHORTLIST_REL',np.where(T['F'][it,5]>0,np.log1p(pool[it])-T['F'][it,1],-1))
    # Use the same SHAMAM distances in sparse and latent population families.
    for tag,withf in [('POP',False),('FREQ',True)]:
        guard(a);r=reps[tag]
        with threadpool_limits(limits=a.ml_threads):
            a0=d.transform(r,tokens(A,withf));t0=d.transform(r,tokens(T,withf))
            M=d.pair_metric(a0,t0,ia,it,r,a)
        for j,k in enumerate(d.METRICS):add(tag+'_MET_'+k,M[:,j])
        del a0,t0,M;gc.collect()
    return np.column_stack(xs),ns
def phase_data(a,db,folder,load,z,am,keys,rep=None):
    guard(a);D=load(z);T=d.meta_frame(db,folder/f'targets_{z}.parquet')
    need(np.array_equal(T.id.to_numpy(),D['t'].eid.to_numpy()),'target/profile order')
    need(D['t'].truth.is_unique and D['t'].eid.is_unique,'target grain')
    ep=D['ep'];ar=D['ar'];need(len(ep)==len(ar)==len(D['X'])==len(D['y']),'pair grain')
    need(np.all((ar>=0)&(ar<len(am))) and np.all((ep>=0)&(ep<len(T))),'pair index')
    need(np.array_equal(D['y'],D['t'].known.to_numpy(bool)[ep]&(D['t'].truth.to_numpy()[ep]==am.id.to_numpy()[ar])),'pair labels/cache order')
    mask=db.execute(f'SELECT id FROM {pq([folder/f"mask_{z}.parquet"])}').fetchdf().id
    allowed=~am.id.isin(mask).to_numpy();need(allowed[ar].all(),'masked reference in shortlist')
    ref=keys.loc[allowed].copy()
    unique=np.unique(ar);local=np.searchsorted(unique,ar)
    # Context for only the anchors in the fixed candidate union; frequency
    # denominators nonetheless include the full unmasked historic reference.
    A=context(db,keys.iloc[unique].reset_index(drop=True),ref)
    TT=context(db,profile_keys(T,'first'),ref)
    if rep is None:rep=make_rep(a,TT)
    extra,names=pair_add(a,A,TT,local,ep,rep,D['counts'])
    D['X']=np.column_stack((D['X'],extra)).astype(np.float32,copy=False);D['names']=D['names']+names
    t.safe_features(D['names']);need(np.isfinite(D['X']).all(),'nonfinite enriched features')
    log('TERRITORY_READY',a.uf,z,len(T),len(ep),'columns',len(D['names']),'municipality',int((TT['X'][:,3]>0).sum()),'age_sex',int((TT['X'][:,4]>0).sum()))
    return D,TT,rep
def cols_for(names,family,rep):
    def keep(n):
        if n.startswith('ROUTE_'):return False # same frozen union for every arm
        if family=='CTRL' and n.startswith(('POP_','FREQ_')):return False
        if family=='POP' and n.startswith('FREQ_'):return False
        if rep=='RAW' and ('_SVD_' in n or 'svd' in n.lower() or 'mahal' in n.lower()):return False
        return True
    return np.flatnonzero([keep(n) for n in names])
def expname(x):return '_'.join(x)
def fit(a,D,spec,ix):
    family,rep,kind=spec;sel=cols_for(D['names'],family,rep)
    if kind=='HGB':m=HistGradientBoostingClassifier(max_iter=150,max_leaf_nodes=31,min_samples_leaf=45,learning_rate=.08,l2_regularization=4,early_stopping=False,random_state=53)
    elif kind=='RF':m=RandomForestClassifier(n_estimators=120,max_depth=20,min_samples_leaf=5,max_features='sqrt',n_jobs=a.ml_threads,random_state=53)
    elif kind=='ET':m=ExtraTreesClassifier(n_estimators=120,max_depth=22,min_samples_leaf=5,max_features='sqrt',n_jobs=a.ml_threads,random_state=53)
    else:raise ValueError(kind)
    y=D['y'][ix];need(y.sum()>20 and (~y).sum()>20,'rank training support')
    with threadpool_limits(limits=a.ml_threads):m.fit(D['X'][np.ix_(ix,sel)],y,sample_weight=np.where(y,1.,y.sum()/(~y).sum()))
    return sel,m
def predict(a,D,obj):
    sel,m=obj;out=np.empty(len(D['y']),np.float32)
    if hasattr(m,'n_jobs'):m.n_jobs=a.ml_threads
    with threadpool_limits(limits=a.ml_threads):
        for lo in range(0,len(out),50000):
            guard(a);sl=slice(lo,lo+50000);out[sl]=m.predict_proba(D['X'][sl,sel])[:,1]
    return out
def topdata(D,p,spec):
    sel=cols_for(D['names'],*spec[:2]);top=h.top_data(D,p,'SHAMAM_HGB',sel)
    # The no-SVD arm does not receive the latent route agreement flag.
    if spec[1]=='RAW':
        top['dual'][:]=False;top['X'][:,-2]=0.
    return top
def metrics(a,D,C,top,prob,ps,spec,phase,folds=None):
    name=expname(spec);rr,pc=b.evaluation(a.uf,name,phase,D,top,prob,ps,folds)
    tt=D['t'];out=[];pop=C['pop']
    bins=np.select([~np.isfinite(pop)|(pop<=0),pop<10000,pop<50000,pop<100000,pop<500000],
                   ['SEM_POP','ATE_10K','10_50K','50_100K','100_500K'],default='500K_MAIS')
    for tier in TIERS:
        mask=np.zeros(len(tt),bool)
        for policy in ps[tier].values():mask|=b.apply(top,prob,policy)
        for k in sorted(set(bins)):
            ii=np.flatnonzero(bins==k)
            out.append(dict(uf=a.uf,experiment=name,phase=phase,tier=tier,pop_faixa=k,
                            **t.met(tt.iloc[ii],mask[ii],top['good'][ii])))
    kr=t.met(tt,top['has'],top['good'])
    rk=dict(uf=a.uf,experiment=name,phase=phase,**kr)
    # Candidate recall ceiling same for all arms, no claim of true identity.
    rk['shortlist_known_hits']=int(np.unique(D['ep'][D['y']]).size)
    rk['municipal_coverage']=float((C['X'][:,3]>0).mean())
    rk['age_sex_coverage']=float((C['X'][:,4]>0).mean())
    return rr,pc,out,rk
def worker(a):
    need(sha(d.__file__)==PIN_D and sha(h.__file__)==PIN_H,'parent code mismatch')
    load,old,priv=h.frozen_input(a);folder=d.BUNDLE/a.uf/'LONG'
    fitz,gatez,calz=d.SCENARIOS['LONG']
    # Only the three explicitly whitelisted DEV blocks are opened.
    markers={z:sha(priv/(z+'.json')) for z in (fitz,gatez,calz)}
    fp=dict(code=sha(__file__),uf=a.uf,scope=SCOPE,old=old,markers=markers,population=sha(a.pop/'status.json'),
       sex_col=a.sex_col,age_col=a.age_col,male=a.male,female=a.female,plan=PLAN,neg=a.max_neg)
    fp=json.loads(json.dumps(fp,sort_keys=True));d.bind(a.output/'manifest.json',fp)
    db=b.con(a,memory=a.memory,threads=a.sql_threads)
    try:
        status(a,'V5L_RUNNING',stage='DEMOGRAPHY',experiments_done=0,experiments_planned=len(PLAN),cal_completed=0)
        demography(a,db)
        # Historical profile order matches frozen V5D candidate indices.
        am=d.meta_frame(db,folder/'anchors.parquet');need(am.id.is_unique,'anchor grain')
        K=profile_keys(am,'last')
        status(a,'V5L_RUNNING',stage='FIT_FEATURES')
        F,FC,rep=phase_data(a,db,folder,load,fitz,am,K)
        S=pd.DataFrame([dict(family=k,vocabulary=len(r['cv'].vocabulary_),components=r['n'],explained=r['explained']) for k,r in rep.items()])
        S.to_csv(a.output/'representacoes.tsv',sep='\t',index=False)
        # Deterministic equal FIT negative sampling across arms.
        rng=np.random.default_rng(221);pos=np.flatnonzero(F['y']);neg=np.flatnonzero(~F['y'])
        if len(neg)>a.max_neg:neg=np.sort(rng.choice(neg,a.max_neg,replace=False))
        ix=np.sort(np.r_[pos,neg])
        status(a,'V5L_RUNNING',stage='GATE_FEATURES')
        G,GC,_=phase_data(a,db,folder,load,gatez,am,K,rep)
        need(F['names']==G['names'],'FIT/GATE schema')
        need(set(F['t'].truth).isdisjoint(G['t'].truth),'FIT/GATE overlap')
        name_rows=[];gate=[];ranks=[];sizes=[];front=[];selrows=[];frozen={}
        samples=[]
        for z,D,C in [(fitz,F,FC),(gatez,G,GC)]:
            kn,na,ma=t.reasons(D['t']);samples.append(dict(uf=a.uf,scenario=z,groups=len(kn),known=int(kn.sum()),natural_unknown=int(na.sum()),masked_unknown=int(ma.sum()),pairs=len(D['y']),perfect_ppv_bound05=h.oracle(D)['perfect_ppv_bound05'],perfect_gold_possible=h.oracle(D)['perfect_gold_possible'],municipio_pop_cobertura=float((C['X'][:,3]>0).mean()),sexo_idade_pop_cobertura=float((C['X'][:,4]>0).mean())))
        write(a.output/'amostragem.tsv',samples)
        for spec in PLAN:
            guard(a);name=expname(spec);p=a.private/(name+'_gate.joblib')
            status(a,'V5L_RUNNING',stage='GATE',active=name,experiments_done=len(frozen))
            rec=b.load_file(p,fp)
            if rec is None:
                started=time.monotonic()
                if spec[-1]=='ENS':
                    components=[b.load_file(a.private/(expname((*spec[:2],kind))+'_gate.joblib'),fp) for kind in ('HGB','RF','ET')]
                    need(all(z is not None for z in components),'ensemble components')
                    pp=np.mean([z['pred'] for z in components],axis=0);model=None;del components
                else:
                    model=fit(a,F,spec,ix);pp=predict(a,G,model)
                top=topdata(G,pp,spec);prob,folds,meta=h.gate_oof(a,G,top)
                ps,fr=h.grid(a,G,top,prob)
                rr,pc,sz,rk=metrics(a,G,GC,top,prob,ps,spec,'GATE_DEV',folds)
                rec=dict(model=model,pred=pp,gate=meta,policies=ps,metrics=rr,sizes=sz,rank=rk,
                    seconds=round(time.monotonic()-started,2),frontier=fr)
                b.checkpoint_file(p,rec,fp)
            gate+=rec['metrics'];ranks.append(rec['rank']);sizes+=rec['sizes']
            for f in rec['frontier']:
                z=f['frontier'] or {};front.append(dict(uf=a.uf,experiment=name,band=f['band'],hard=f['hard'],
                     gridpoints=f['gridpoints'],accepted=z.get('accepted',0),correct=z.get('correct',0),precision=z.get('precision',0),
                     recall=z.get('recall',0),bound05=z.get('projected_ppv_l95_05',0)))
            frozen[name]=rec['policies']
            for tier,bands in rec['policies'].items():
                for band,policy in bands.items():selrows.append(dict(uf=a.uf,experiment=name,tier=tier,band=band,policy=json.dumps(policy,sort_keys=True)))
            for j in cols_for(F['names'],*spec[:2]):name_rows.append(dict(experiment=name,feature=F['names'][j]))
            write(a.output/'atributos.tsv',name_rows);write(a.output/'metricas_gate.tsv',gate);write(a.output/'rank.tsv',ranks)
            write(a.output/'territorios.tsv',sizes);write(a.output/'fronteiras.tsv',front);write(a.output/'seletores.tsv',selrows)
            status(a,'V5L_RUNNING',experiments_done=len(frozen));log('GATE_DONE',a.uf,name,len(frozen),'/',len(PLAN))
            del rec;gc.collect()
        d.bind(a.output/'freeze_dev.json',dict(scope=SCOPE,policies=frozen,selection='GATE_ONLY',test_consumed=False))
        past=set(F['t'].truth)|set(G['t'].truth);names=F['names'];del F,FC,G,GC;gc.collect()
        status(a,'V5L_RUNNING',stage='CAL_FEATURES')
        A,AC,_=phase_data(a,db,folder,load,calz,am,K,rep)
        need(A['names']==names and past.isdisjoint(A['t'].truth),'CAL schema/person overlap')
        kn,na,ma=t.reasons(A['t']);samples.append(dict(uf=a.uf,scenario=calz,groups=len(kn),known=int(kn.sum()),natural_unknown=int(na.sum()),masked_unknown=int(ma.sum()),pairs=len(A['y']),perfect_ppv_bound05=h.oracle(A)['perfect_ppv_bound05'],perfect_gold_possible=h.oracle(A)['perfect_gold_possible'],municipio_pop_cobertura=float((AC['X'][:,3]>0).mean()),sexo_idade_pop_cobertura=float((AC['X'][:,4]>0).mean())))
        write(a.output/'amostragem.tsv',samples)
        results=[];pcs=[];done=0
        for spec in PLAN:
            guard(a);name=expname(spec);status(a,'V5L_RUNNING',stage='CAL',active=name,cal_completed=done)
            p=a.private/(name+'_cal.joblib');rec=b.load_file(p,fp)
            if rec is None:
                z=b.load_file(a.private/(name+'_gate.joblib'),fp);need(z is not None,'gate checkpoint')
                if spec[-1]=='ENS':
                    pp=[]
                    for kind in ('HGB','RF','ET'):
                        component=b.load_file(a.private/(expname((*spec[:2],kind))+'_cal.joblib'),fp);need(component is not None,'CAL ensemble component');pp.append(component['pred'])
                    pred=np.mean(pp,axis=0);del pp
                else:pred=predict(a,A,z['model'])
                top=topdata(A,pred,spec);prob=h.apply_meta(a,top,z['gate'])
                rr,pc,sz,rk=metrics(a,A,AC,top,prob,z['policies'],spec,'CAL_DEV')
                rec=dict(pred=pred,metrics=rr,pcdt=pc,sizes=sz,rank=rk);b.checkpoint_file(p,rec,fp);del z
            results+=rec['metrics'];pcs+=rec['pcdt'];sizes+=rec['sizes'];ranks.append(rec['rank']);done+=1
            write(a.output/'metricas.tsv',results);write(a.output/'pcdt.tsv',pcs);write(a.output/'territorios.tsv',sizes);write(a.output/'rank.tsv',ranks)
            status(a,'V5L_RUNNING',cal_completed=done);log('CAL_DONE',a.uf,name,done,'/',len(PLAN));del rec;gc.collect()
        # Every arm reported, not selected on CAL. GOLD is still only DEV.
        summary=[r for r in results if r['scenario']=='ALL' and r['band']=='UNION']
        write(a.output/'ranking.tsv',summary)
        status(a,'V5L_COMPLETE',stage='COMPLETE',active=None,cal_completed=done,
            note='Exposed DEV only. No new blocking. RAW omits latent features, not historical SVD retrieval. Population frequencies are not person probabilities.')
    finally:db.close()
def pack(a):
    names=('status.json','manifest.json','freeze_dev.json','amostragem.tsv','populacao_cq.tsv','representacoes.tsv','atributos.tsv',
           'metricas_gate.tsv','metricas.tsv','pcdt.tsv','territorios.tsv','rank.tsv','fronteiras.tsv','seletores.tsv','ranking.tsv')
    tmp=a.archive.with_suffix('.tmp')
    with tarfile.open(tmp,'w:gz') as tar:
        for n in names:
            p=a.output/n
            if p.is_file() and not p.is_symlink():tar.add(p,arcname=n)
    os.replace(tmp,a.archive)
def selftest():
    sm,am,c=domain_mapping(['M','F'],['0 a 4','5 a 9','10 e mais'],'faixa_etaria',None,None)
    assert dict(sm)=={'M':1,'F':2} and am[-1]==('10 e mais',10,130) and not c
    try:domain_mapping(['0','1'],['0 a 4','5 e mais'],'idade',None,None)
    except RuntimeError:pass
    else:raise AssertionError('ambiguous sex accepted')
    with duckdb.connect() as db:
        db.execute("""CREATE TEMP TABLE munpop AS SELECT * FROM (VALUES ('310620',2026,300),('520870',2026,50)) x(co_ibge,ano,qt_populacao);
            CREATE TEMP TABLE national AS SELECT 2026 ano,350::DOUBLE N;
            CREATE TEMP TABLE demopop AS SELECT * FROM (VALUES
            ('310620',2026,1,20,24,30),('310620',2026,1,25,29,40),('310620',2026,2,20,24,32),
            ('520870',2026,1,20,24,5)) x(mun,yr,sx,alo,ahi,pop)""")
        K=pd.DataFrame(dict(mun=['310620','520870','310620','999999'],yr=[2026]*4,sx=[1,1,1,2],lo=[24,20,29,20],hi=[25,21,30,21],birth=[2000]*4))
        C=context(db,K,K.iloc[:3])
        assert C['demo'][0]==70 and C['demo'][1]==5 and np.isnan(C['demo'][2]) and np.isnan(C['pop'][3])
        assert C['X'][0,4]==1 and C['X'][2,4]==0 and C['F'][0,0]>C['F'][1,0]
        P=pd.DataFrame(dict(m0=[2026*12],m1=[2026*12],blo=[2000*12],bhi=[2000*12+12],sx=[1],first_mun=['3106200'],last_mun=['520870']))
        k=profile_keys(P,'first');assert k.mun.iloc[0]=='310620' and k.lo.iloc[0]==25 and k.hi.iloc[0]==26
        a=SimpleNamespace(ml_threads=2,fixture=True,deadline=time.monotonic()+120,min_free_gib=0,max_rss_gib=999)
        C={k:np.repeat(x,15,axis=0) for k,x in C.items()}
        rep=make_rep(a,C);X,ns=pair_add(a,C,C,np.array([0,10,20,30]),np.array([20,0,30,10]),rep,np.ones(len(C['X'])))
        assert np.isfinite(X).all() and X.shape[1]==len(ns)
        names=['CLI_COUNT_L2','CLI_SVD_COS','ROUTE_SVD32']+ns
        for f in ('CTRL','POP','FREQ'):
            for r in ('RAW','SVD'):
                sel=cols_for(names,f,r);n=[names[i] for i in sel]
                assert not any(x.startswith('ROUTE') for x in n)
                if r=='RAW':assert not any('SVD' in x for x in n)
        assert len(cols_for(names,'FREQ','SVD'))>len(cols_for(names,'POP','SVD'))
    # End-to-end fitted ranker, gate, 5 grouped folds, policy and checkpoint.
    rng=np.random.default_rng(53);n=1800;known=np.arange(n)<600
    ep=np.repeat(np.arange(n),2);y=known[ep]&(np.arange(2*n)%2==0)
    tt=pd.DataFrame(dict(eid=[f'e{i}' for i in range(n)],truth=[f't{i}' for i in range(n)],
        known=known,unknown_reason=np.where(known,'KNOWN',np.where(np.arange(n)<1200,'NATURAL','MASKED')),
        scenario='GATE_LONG',pcdts=[('TEST_PC',)]*n))
    X=np.column_stack([np.where(y,1.,.1)+rng.normal(0,.01,len(y)),rng.uniform(.1,1,len(y)),rng.uniform(0,1,len(y))]).astype(np.float32)
    D=dict(t=tt,ep=ep,ar=np.arange(len(ep)),y=y,X=X,names=['CLI_COUNT_OVERLAP','MED_COUNT_OVERLAP','POP_LOG_MUN'],
        base=np.ones(len(ep),bool),gap=np.full(len(ep),20),birth=np.ones(len(ep)),sx=np.ones(len(ep),bool),
        votes=np.ones(len(ep)),counts=np.full(n,2))
    C=dict(pop=np.full(n,5000.),X=np.ones((n,len(POPNAMES))))
    a.uf='GO'
    spec=('POP','RAW','HGB');obj=fit(a,D,spec,np.arange(len(ep)));pred=predict(a,D,obj)
    top=topdata(D,pred,spec);pr,folds,meta=h.gate_oof(a,D,top)
    assert set(folds)==set(range(5)) and (top['good']<=known).all() and top['good'].sum()>=590
    ps,fr=h.grid(a,D,top,pr)
    rows,pcs,sz,rk=metrics(a,D,C,top,pr,ps,spec,'CAL_DEV',folds)
    assert rows and pcs and sz and rk['shortlist_known_hits']==600 and not h.oracle(D)['perfect_gold_possible']
    with TemporaryDirectory() as td:
        p=Path(td)/'model.joblib';fp={'test':True}
        b.checkpoint_file(p,dict(model=obj,policies=ps),fp)
        r=b.load_file(p,fp);assert np.allclose(pred,predict(a,D,r['model']))
    demographic_regression()
    print('SELFTEST_OK V5L.1: 27-year POPSVS ingestion/replay, DuckDB drained results, 80+, age/sex, sparse+SVD, ranker, grouped gate and policy',flush=True)
def demographic_regression():
    # Real ingestion code, 27 files, identical POPSVS schema + exact domains,
    # parquet COPY, temporary mappings, municipal/national conservation and
    # cached second pass. Exercises DuckDB 2.x execute/register/unregister.
    with TemporaryDirectory() as td:
        root=Path(td)
        pop=root/'pop';private=root/'private';out=root/'out'
        for p in (pop/'raw',private,out):p.mkdir(parents=True)
        a=SimpleNamespace(pop=pop,private=private,output=out,sex_col=None,
            age_col=None,male=None,female=None,fixture=True,
            deadline=time.monotonic()+180,min_free_gib=0,max_rss_gib=999,
            ml_threads=2,uf='GO')
        entries=[]
        with duckdb.connect() as db:
            for yr in range(2000,2027):
                p=pop/'raw'/f'{yr}.parquet'
                db.execute(f"""COPY (SELECT co_municipio,{yr}::INTEGER ano,
                    sx::VARCHAR sexo,lpad(ag::VARCHAR,3,'0') idade,
                    (CASE WHEN co_municipio='3106200' THEN 2 ELSE 1 END)::BIGINT populacao
                    FROM (VALUES ('3106200'),('5208707')) m(co_municipio),
                    range(1,3) s(sx),range(81) ag(ag)) TO {q(p)} (FORMAT PARQUET)""").fetchall()
                entries.append(dict(year=yr,sha256=sha(p),municipalities=2,total=486))
            annual=pop/'populacao_municipal.parquet'
            db.execute(f"""COPY (SELECT co_ibge,ano::INTEGER ano,qt_populacao::BIGINT qt_populacao
                FROM (VALUES ('310620',324),('520870',162)) m(co_ibge,qt_populacao),
                range(2000,2027) y(ano)) TO {q(annual)} (FORMAT PARQUET)""").fetchall()
        atomic(pop/'status.json',dict(status='POP_COMPLETE',edition=EDITION,mode='LOCAL',
            start=2000,end=2026,proxy_2026=False,national_totals_verified=True,
            total_sha256=sha(annual),entries=entries))
        first=None
        for replay in (False,True):
            with duckdb.connect() as db:
                demography(a,db)
                K=pd.DataFrame(dict(mun=['310620','310620','310620','520870','999999'],
                    yr=[2026]*5,sx=[1,1,2,2,1],lo=[79,80,95,20,80],
                    hi=[80,80,97,21,82],birth=[1945,1945,1930,2005,1945]))
                P=populations(db,K)
                assert list(P[:4,1])==[4,2,2,2] and np.isnan(P[4,1])
                assert list(P[:4,0])==[324,324,324,162]
                assert (P[:,2]==486).all()
                # Repeat queries/registers on the same connection.
                assert np.allclose(P,populations(db,K),equal_nan=True)
                assert db.execute("SELECT count(*) FROM demopop").fetchall()[0][0]==27*324
                z={p.name:sha(p) for p in private.glob('population_*.parquet')}
                assert len(z)==27
                if replay:assert z==first
                else:first=z
        assert len(pd.read_csv(out/'populacao_cq.tsv',sep='\t'))==27
        print('POP_REGRESSION_OK',duckdb.__version__, '27/27 years, exact municipal totals, verified cache replay, 80+')
def main():
    os.umask(0o077);p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('worker','self-test','pack'));p.add_argument('--uf',choices=('GO','SP'),default='SP')
    p.add_argument('--output',type=Path);p.add_argument('--archive',type=Path);p.add_argument('--pop',type=Path,default=POP)
    p.add_argument('--sex-col');p.add_argument('--age-col');p.add_argument('--male');p.add_argument('--female')
    p.add_argument('--budget-min',type=int,default=360);p.add_argument('--memory',default='6GB');p.add_argument('--max-neg',type=int,default=300000)
    p.add_argument('--ml-threads',type=int,default=4);p.add_argument('--sql-threads',type=int,default=2)
    p.add_argument('--min-free-gib',type=int,default=5);p.add_argument('--max-rss-gib',type=int,default=23);p.add_argument('--max-cache-gib',type=int,default=160)
    a=p.parse_args()
    if a.mode=='self-test':selftest();return
    need(a.output is not None,'output required');a.output=safe(a.output)
    if a.mode=='pack':need(a.archive is not None,'archive required');pack(a);return
    a.start=time.monotonic();a.deadline=a.start+a.budget_min*60;a.progress={}
    a.old_output=d.OUT/'SP' if a.uf=='SP' else d.PIPE
    need(os.uname().nodename.split('.')[0]==('bureta' if a.uf=='SP' else 'pipeta'),'host/UF mismatch')
    a.private=safe(a.output/'private');a.cache=safe(a.output/'private/cache')
    b.guard=guard
    with (a.output/'.worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:worker(a)
        except (b.Budget,KeyboardInterrupt) as e:status(a,'V5L_BUDGET_STOP',reason=str(e));raise SystemExit(75)
        except Exception as e:status(a,'V5L_FAILED',error_type=type(e).__name__,detail=str(e)[:300]);raise
if __name__=='__main__':main()
