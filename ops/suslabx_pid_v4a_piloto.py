#!/usr/bin/env python3
"""Exploratory V4A: TF-IDF/SVD retrieval and conservative cluster diagnostics.
Reuses completed V2/V3 Parquet, only previously inspected CAL_GAP labels.
No final-test selection, production linkage, PID assignment or publication.
"""
import os
for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='1'
import argparse, csv, hashlib, json, math, fcntl
from collections import defaultdict, Counter
from pathlib import Path
import duckdb
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.decomposition import TruncatedSVD
from sklearn.preprocessing import normalize

FIELDS=('meds','cids','muns','cneses','regimens','dose_patterns')
UFS=('GO','SP')
def lit(x):return "'" + str(x).replace("'","''") + "'"
def rq(paths):return "read_parquet(["+','.join(lit(x) for x in paths)+"],union_by_name=true,hive_partitioning=false)"
def jsonread(p):return json.loads(p.read_text())
def atomic(path,data):
    t=path.with_suffix('.tmp');t.write_text(json.dumps(data,sort_keys=True,indent=2,allow_nan=False)+'\n');os.replace(t,path)
def tokens(r):
    return [f'{f}:{v}' for f in FIELDS for v in (r.get(f) or []) if v is not None and str(v)]
def identity(x):return x
def vec_fit(documents,dim):
    v=TfidfVectorizer(analyzer=identity,binary=True,min_df=2,max_features=200000,dtype=np.float32)
    mat=v.fit_transform(documents)
    d=min(dim,mat.shape[0]-1,mat.shape[1]-1)
    if d<2:raise RuntimeError("insufficient training rows/features for SVD")
    s=TruncatedSVD(n_components=d,n_iter=7,random_state=731)
    s.fit(mat)
    return v,s
def transform(v,s,docs):
    sparse=v.transform(docs); z=normalize(s.transform(sparse),norm='l2').astype(np.float32)
    return z
def checked(run,p):
    mark=jsonread(p.parent/'done.json'); md=jsonread(run/'manifest.json')['digest']
    st=p.stat()
    if mark['digest']!=md or mark['files'].get(p.name)!=st.st_size:raise RuntimeError('bad checkpoint '+str(p))
    return [str(p),st.st_size,st.st_mtime_ns]
def paths(run,period,uf):
    return [run/'private'/f'ep_{period}_{uf}_{i:02d}'/'episodios.parquet' for i in range(16)]
def audits(run,period):
    return [run/'private'/f'audit_{period}_{i:02d}'/'auditoria.parquet' for i in range(8)]
def dict_rows(c,q):
    cur=c.execute(q);cols=[x[0] for x in cur.description];return [dict(zip(cols,x)) for x in cur.fetchall()]
def aggregate(c,source,where='TRUE'):
    # Group by opaque reference in bounded shards; no authorization or reference enters the feature vector.
    agg=','.join(f'list_sort(list_distinct(flatten(list({f})))) AS {f}' for f in FIELDS)
    q=f"""SELECT ref,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,min(m0) m0,max(m1) m1,{agg}
      FROM {source} WHERE {where} GROUP BY ref HAVING sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL AND blo<=bhi+1"""
    return dict_rows(c,q)
def anchor_table(c,v2,plan,uf,name,filter_expr='TRUE'):
    # Dev-only exclusion of V3 reserve, plus exact V3 unknown masking in CAL.
    e=paths(v2,plan['anchor'],uf); a=audits(v2,plan['anchor'])
    c.execute(f"""CREATE TEMP TABLE {name} AS SELECT e.ref,e.blo,e.bhi,e.sx,e.m0,e.m1,{','.join('e.'+f for f in FIELDS)}
      FROM {rq(e)} e JOIN {rq(a)} g USING(ref) WHERE g.ok AND {filter_expr}
       AND NOT EXISTS(SELECT 1 FROM held h WHERE h.ref=e.ref)""").fetchall()
def birthyear(r):return math.floor((r['blo']+r['bhi'])/24)
def compat(a,b):return a['sx']==b['sx'] and max(a['blo']-b['bhi'],b['blo']-a['bhi'],0)<=6
def query_index(index,refs,vecs,qrow,qvec,k):
    # Exact cosine inside broad demographic strata. ANN is a later substitute
    # only after comparing recall with exact search. No match is accepted here.
    if not np.any(qvec):return [],0
    y=birthyear(qrow); chunks=[index.get((qrow['sx'],i)) for i in range(y-2,y+3)]
    ix=np.concatenate([a for a in chunks if a is not None]) if any(a is not None for a in chunks) else np.empty(0,dtype=int)
    if not len(ix):return [],0
    lo,hi=qrow['blo'],qrow['bhi']
    # Numeric metadata arrays serve as prefilter, including plausible month gap.
    ix=ix[(refs['blo'][ix]<=hi+6)&(refs['bhi'][ix]>=lo-6)]
    if not len(ix):return [],0
    scores=vecs[ix]@qvec
    # Repeatable tie order. Report candidate pool, not accepted links.
    if len(ix)>k:
        kth=np.partition(scores,len(scores)-k)[len(scores)-k]
        eligible=np.flatnonzero(scores>=kth)
    else:eligible=np.arange(len(ix))
    order=sorted(eligible,key=lambda j:(-float(scores[j]),str(refs['ref'][ix[j]])))[:k]
    return [str(refs['ref'][ix[j]]) for j in order],len(ix)
def make_clusters(rows):
    """Very conservative diagnostic on already subsampled CAL episodes.
    Reciprocal unique adjacent links only, complete-link cluster constraints.
    Does not read truth, reference, or candidate scores.
    """
    def gkey(r):
        return (r['sx'],r['first_mun'],r['first_cnes'])
    def pair_ok(a,b):
        # No overlapping authorizations. Same single known facility/municipality,
        # common medication and indication; require shared birth interval.
        if gkey(a)!=gkey(b) or not all(gkey(a)) or a['sx'] not in (1,2):return False
        if any(len(set(r[f] or []))!=1 for r in (a,b) for f in ('muns','cneses')):return False
        if set(a['muns'] or [])!=set(b['muns'] or []) or set(a['cneses'] or [])!=set(b['cneses'] or []):return False
        return (max(a['blo'],b['blo'])<=min(a['bhi'],b['bhi'])
                and bool(set(a['meds'] or [])&set(b['meds'] or []))
                and bool(set(a['cids'] or [])&set(b['cids'] or []))
                and (a['m1']<b['m0'] or b['m1']<a['m0']))
    start=defaultdict(list)
    for i,r in enumerate(rows): start[(gkey(r),r['m0'])].append(i)
    nxt=defaultdict(list);prev=defaultdict(list)
    for i,r in enumerate(rows):
        for delta in (1,2):
            for j in start.get((gkey(r),r['m1']+delta),[]):
                if pair_ok(r,rows[j]):nxt[i].append(j);prev[j].append(i)
    parent=list(range(len(rows)));members={i:[i] for i in range(len(rows))}
    def root(i):
        while parent[i]!=i:i=parent[i]
        return i
    for i in sorted(nxt,key=lambda i:(rows[i]['m1'],rows[i]['eid'])):
        if len(nxt[i])!=1:continue
        j=nxt[i][0]
        if len(prev[j])!=1:continue
        x,y=root(i),root(j)
        if x==y:continue
        combined=members[x]+members[y]
        if len(combined)>4:continue
        rr=[rows[k] for k in combined]
        if max(z['m1'] for z in rr)-min(z['m0'] for z in rr)>18:continue
        if max(z['blo'] for z in rr)>min(z['bhi'] for z in rr):continue
        if not all(pair_ok(rows[k],rows[l]) for k in members[x] for l in members[y]):continue
        if not set.intersection(*(set(z['meds'] or []) for z in rr)):continue
        if not set.intersection(*(set(z['cids'] or []) for z in rr)):continue
        parent[y]=x;members[x]=combined;del members[y]
    return list(members.values())
def merged(rows):
    a=rows[0].copy()
    for f in FIELDS:a[f]=sorted(set().union(*(set(r.get(f) or []) for r in rows)))
    a['blo']=max(r['blo'] for r in rows);a['bhi']=min(r['bhi'] for r in rows)
    a['m0']=min(r['m0'] for r in rows);a['m1']=max(r['m1'] for r in rows)
    return a

def pilot(a,uf,v2,v3,plans,output):
    cal=plans['CAL_GAP_'+uf];fit=plans['FIT_A_'+uf]
    fit_sample=v3/'private'/f'sample_FIT_A_{uf}'/'targets.parquet'
    cal_sample=v3/'private'/f'sample_CAL_{uf}'/'targets.parquet'
    held=v3/'private'/'reserve'/'heldout.parquet'
    baseline=v3/'private'/f'pairs_CAL_GAP_{uf}'/'targets.parquet'
    pairfile=v3/'private'/f'pairs_CAL_GAP_{uf}'/'pairs.parquet'
    src=[checked(v3,x) for x in (fit_sample,cal_sample,held,baseline,pairfile)]
    src+=[checked(v2,x) for plan in (fit,cal) for x in paths(v2,plan['anchor'],uf)+audits(v2,plan['anchor'])]
    src+=[checked(v2,x) for x in paths(v2,cal['target'],uf)+audits(v2,cal['target'])]
    manifest={'uf':uf,'fit':fit,'cal':cal,'sources':src,'feature_fields':FIELDS,'candidate_k':a.top_k,'fit_cap':a.fit_cap,'target_cap':a.target_cap,'dim':a.dim,'shards':a.shards,'code_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    mf=output/'manifest.json'
    if mf.exists() and jsonread(mf)!=json.loads(json.dumps(manifest)):raise RuntimeError('configuration changed; use another output directory')
    atomic(mf,manifest)
    done=output/'result.json'
    if done.exists():return jsonread(done)
    spill=output/'spill';spill.mkdir(exist_ok=True)
    c=duckdb.connect()
    c.execute("SET threads=1");c.execute("SET preserve_insertion_order=false");c.execute("SET memory_limit="+lit(a.memory));c.execute("SET temp_directory="+lit(spill))
    try:
        c.execute('CREATE TEMP VIEW held AS SELECT DISTINCT ref FROM '+rq([held]))
        c.execute('CREATE TEMP VIEW fit_sample AS SELECT DISTINCT ref FROM '+rq([fit_sample]))
        c.execute('CREATE TEMP VIEW cal_sample AS SELECT DISTINCT ref FROM '+rq([cal_sample]))
        if c.execute('SELECT count(*) FROM fit_sample JOIN cal_sample USING(ref)').fetchone()[0]!=0:raise RuntimeError('FIT/CAL overlap')
        if c.execute('SELECT count(*) FROM (SELECT ref FROM fit_sample UNION SELECT ref FROM cal_sample) t JOIN held USING(ref)').fetchone()[0]!=0:raise RuntimeError('held-out overlap')
        c.execute(f"""CREATE TEMP TABLE fit_ref AS SELECT ref FROM fit_sample ORDER BY hash('v4a_fit:'||ref),ref LIMIT {a.fit_cap}""")
        anchor_table(c,v2,fit,uf,'fit_anc','e.ref IN (SELECT ref FROM fit_ref)')
        fit_docs=[tokens(r) for r in aggregate(c,'fit_anc')]
        fit_docs=[x for x in fit_docs if x]
        v,s=vec_fit(fit_docs,a.dim)
        del fit_docs
        c.execute('DROP TABLE fit_anc')
        print(uf,'FIT SVD complete',len(v.vocabulary_),s.n_components,flush=True)
        # The identical anchor masking used in V3 CAL_GAP.
        filt="NOT (e.ref IN (SELECT ref FROM cal_sample) AND hash('v3_open:'||e.ref)%5=0)"
        anchor_table(c,v2,cal,uf,'cal_anc',filt)
        # Verify reference availability against V3 before vectorization. This
        # detects incompatible DuckDB hash semantics or source changes.
        c.execute(f"CREATE TEMP TABLE cal_truth AS SELECT DISTINCT truth,known FROM {rq([baseline])} WHERE truth IS NOT NULL")
        mismatch=c.execute("SELECT count(*) FROM cal_truth t WHERE t.known IS DISTINCT FROM EXISTS(SELECT 1 FROM cal_anc a WHERE a.ref=t.truth)").fetchone()[0]
        if mismatch:raise RuntimeError(f'CAL anchor availability differs from V3: {mismatch}')

        zparts=[];ids=[];meta={x:[] for x in ('blo','bhi','sx','year')}
        for sh in range(a.shards):
            r=aggregate(c,'cal_anc',f'hash(ref)%{a.shards}={sh}')
            if not r:continue
            z=transform(v,s,[tokens(x) for x in r])
            nonzero=np.flatnonzero(np.linalg.norm(z,axis=1)>0)
            if len(nonzero):
                zparts.append(z[nonzero]);ids.extend(r[i]['ref'] for i in nonzero)
                for col in ('blo','bhi','sx'):meta[col].extend(r[i][col] for i in nonzero)
                meta['year'].extend(birthyear(r[i]) for i in nonzero)
            print(uf,'anchor shard',sh+1,'/',a.shards,'vectors',len(ids),flush=True)
        c.execute('DROP TABLE cal_anc')
        if not zparts:raise RuntimeError('empty reference index')
        z=np.concatenate(zparts);del zparts
        refs={'ref':np.array(ids,dtype=object),**{x:np.asarray(q,dtype=np.int32) for x,q in meta.items()}}
        del ids,meta
        index=defaultdict(list)
        for i,(sx,y) in enumerate(zip(refs['sx'],refs['year'])):index[(sx,y)].append(i)
        index={k:np.asarray(v,dtype=np.int32) for k,v in index.items()}
        # Reuse V3 sample, no additional labeled tokens consumed.
        c.execute(f"""CREATE TEMP TABLE choose AS SELECT * FROM {rq([baseline])}
             ORDER BY hash('v4a_probe:'||eid),eid LIMIT {a.target_cap}""")
        target=dict_rows(c,f"""SELECT e.eid,e.m0,e.m1,e.blo,e.bhi,e.sx,e.first_mun,e.first_cnes,{','.join('e.'+f for f in FIELDS)}
             FROM {rq(paths(v2,cal['target'],uf))} e JOIN choose t USING(eid) ORDER BY eid""")
        labels={r['eid']:r for r in dict_rows(c,'SELECT eid,truth,known,retained,ncand FROM choose')}
        if len(target)!=len(labels) or len({r['eid'] for r in target})!=len(target):raise RuntimeError('target grain mismatch')
        rank={r['eid']:r['rn'] for r in dict_rows(c,f"""SELECT p.eid,min(p.pre_rank) rn FROM {rq([pairfile])} p JOIN choose t USING(eid) WHERE p.y=1 GROUP BY p.eid""")}
        known=sum(bool(x['known']) for x in labels.values())
        b=sum(bool(x['known']) and rank.get(e,10**9)<=a.top_k for e,x in labels.items())
        zg=transform(v,s,[tokens(r) for r in target])
        hits=0;union=0;no_vector=0;pool=[]
        for i,r in enumerate(target):
            lab=labels[r['eid']]
            cand,num=query_index(index,refs,z,r,zg[i],a.top_k)
            pool.append(num);no_vector+=int(not np.any(zg[i]))
            hit=bool(lab['known']) and lab['truth'] in cand
            hits+=hit;union+=(hit or (bool(lab['known']) and rank.get(r['eid'],10**9)<=a.top_k))
        clusters=make_clusters(target)
        # Measure grouping on existing labels only, separately from candidate retrieval.
        multi=[x for x in clusters if len(x)>1]
        purity=0;pairs=0;correct=0;fully_labelled=0;cluster_hits=0;cluster_denom=0
        if multi:
            mrows=[merged([target[i] for i in g]) for g in multi]
            mz=transform(v,s,[tokens(r) for r in mrows])
            for j,g in enumerate(multi):
                labs=[labels[target[i]['eid']] for i in g]
                truths=[l['truth'] for l in labs if l['truth'] is not None]
                if len(truths)==len(g):
                    fully_labelled+=1;purity+=int(len(set(truths))==1)
                    for i in range(len(truths)):
                        for h in range(i+1,len(truths)):
                            pairs+=1;correct+=int(truths[i]==truths[h])
                cand,_=query_index(index,refs,z,mrows[j],mz[j],a.top_k)
                for l in labs:
                    if l['known']:cluster_denom+=1;cluster_hits+=int(l['truth'] in cand)
        def ratio(n,d):return round(n/d,7) if d else None
        result={'uf':uf,'scenario':'CAL_GAP_DEV_ONLY','target_episodes':len(target),'known':known,'reference_vectors':len(z),'svd_components':s.n_components,'vocabulary':len(v.vocabulary_),'top_k_each_route':a.top_k,'baseline_hits':b,'baseline_recall_at_k':ratio(b,known),'svd_hits':hits,'svd_recall_at_k':ratio(hits,known),'union_hits':union,'union_recall_up_to_2k':ratio(union,known),'targets_without_embedding':no_vector,'mean_compatible_pool':round(float(np.mean(pool)),2) if pool else None,'clusters_multi':len(multi),'clustered_episodes':sum(map(len,multi)),'clusters_fully_labelled':fully_labelled,'clusters_pure':purity,'cluster_pairs_labelled':pairs,'cluster_pairs_correct':correct,'cluster_pair_precision_diagnostic':ratio(correct,pairs),'cluster_candidate_known':cluster_denom,'cluster_candidate_hits':cluster_hits,'cluster_candidate_recall_diagnostic':ratio(cluster_hits,cluster_denom),'production_assignments':0,'warning':'Pilot on subsampled development episodes. Group density and precision are not representative of full real data; exact cosine, not ANN. Union has up to twice K candidates and is not a production shortlist.'}
        for path,size,mt in src:
            st=Path(path).stat()
            if (st.st_size,st.st_mtime_ns)!=(size,mt):raise RuntimeError('source changed during pilot: '+path)
        atomic(done,result)
        print(json.dumps(result,ensure_ascii=False),flush=True)
        return result
    finally:c.close()

def selftest():
    docs=[['med:A','cid:X','mun:1'],['med:A','cid:Y','mun:1'],['med:B','cid:X','mun:2'],['med:B','cid:Y','mun:2']]
    v,s=vec_fit(docs,2);z=transform(v,s,docs)
    assert z.shape==(4,2)
    rr={'ref':np.array(['a','b','c','d'],object),'blo':np.array([24000]*4),'bhi':np.array([24012]*4)}
    ix={(1,2000):np.arange(4)}
    row=dict(sx=1,blo=24000,bhi=24012)
    cand,n=query_index(ix,rr,z,row,z[0],2)
    assert n==4 and 'a' in cand,cand
    def episode(i,m,med='A',sx=1):
        return dict(eid=str(i),m0=m,m1=m,blo=24000,bhi=24012,sx=sx,first_mun='X',first_cnes='Y',meds=[med],cids=['D'],muns=['X'],cneses=['Y'],regimens=[],dose_patterns=[])
    cl=make_clusters([episode(1,24100),episode(2,24101),episode(3,24102,'B'),episode(4,24103,sx=2)])
    assert sorted(map(len,cl))==[1,1,2],cl
    assert len(make_clusters([episode(1,24100),episode(2,24101),episode(3,24101)]))==3
    print('SELFTEST_OK: training-only vectorization, exact retrieval, reciprocal/complete-link constraints')
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lake-root',default='/dados/abertos/suslabx');p.add_argument('--v2-run',default='med_traj_v2_go_sp_20261213');p.add_argument('--v3-run',default='med_traj_v3_go_sp_20261215')
    p.add_argument('--output',type=Path);p.add_argument('--uf',nargs='+',choices=UFS,default=list(UFS))
    p.add_argument('--fit-cap',type=int,default=20000);p.add_argument('--target-cap',type=int,default=3000);p.add_argument('--dim',type=int,default=64);p.add_argument('--top-k',type=int,default=64);p.add_argument('--shards',type=int,default=32);p.add_argument('--memory',default='12GB');p.add_argument('--self-test',action='store_true')
    a=p.parse_args()
    if a.self_test:selftest();return
    if not a.output or min(a.fit_cap,a.target_cap,a.dim,a.top_k,a.shards)<2 or a.top_k>96: p.error('output and positive bounded settings required')
    os.umask(0o077);a.output.mkdir(parents=True,exist_ok=True,mode=0o700)
    root=Path(a.lake_root)/'state'/'identity';v2=root/a.v2_run;v3=root/a.v3_run
    for run in (v2,v3):
        j=jsonread(run/'reports'/'final.json')
        if j.get('status')!='FINALIZADO' or j.get('aplicados')!=0:raise RuntimeError('completed unapplied source required')
    plans=jsonread(v3/'manifest.json')['config']['plans']
    with (a.output/'.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        selftest()
        all=[]
        for u in a.uf:
            d=a.output/u;d.mkdir(exist_ok=True,mode=0o700)
            all.append(pilot(a,u,v2,v3,plans,d))
        dst=a.output/'piloto.tsv'
        with dst.open('w',newline='') as f:
            w=csv.DictWriter(f,list(all[0]),delimiter='\t');w.writeheader();w.writerows(all)
        print(dst,flush=True)
if __name__=='__main__':main()
