#!/usr/bin/env python3
"""V5A SP: fail-closed temporal and whole-episode pruning, frozen policies.

This wrapper never changes V5A's code/config fingerprints, source, model
weights, thresholds, population or GO checkpoints. An abstention is not a
positive linkage. All candidate pairs of surviving episodes are preserved.
"""
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import suslabx_pid_v5a_integral as v

PIN = 'c7fe85ca9dcf1b93aeefdb59771491c414a178959dc5822b05769dc7b5b2695c'
GAP = 6
CAP = 64

class EmptyHardBlock(Exception):
    pass

def temporal_sql(samples, profile, upper):
    # Group by exact sample filename; check all target joins before skipping.
    sample = v.pq(samples).replace('hive_partitioning=false',
                                  'filename=true,hive_partitioning=false')
    return f"""SELECT s.filename AS file,count(*) n,count(DISTINCT s.eid) ne,
        count(p.m0) dated,min(p.m0) m0,max(p.m0) mmax,
        count(*) FILTER (WHERE p.m0>{int(upper)}) outside
        FROM {sample} s LEFT JOIN {v.pq([profile])} p USING(eid)
        GROUP BY s.filename ORDER BY s.filename"""

def eligible_sql(block):
    return f"""SELECT DISTINCT t.eid FROM {v.pq([block[1]])} t
        JOIN {v.pq([block[0]])} f USING(eid)
        WHERE t.ncand<={CAP} AND t.cep_n<={CAP} AND t.union_n<={CAP}
          AND f.sex_match=1 AND f.gap_months BETWEEN 0 AND {GAP}"""

def triage(a,c,u,plans,iv):
    v.need(tuple(u.e.SCOPES['RECENT'][:2])==(0,GAP),'RECENT changed')
    v.need(set(u.l.VIEWS)==set(u.m.VIEWS)==set(u.h.CONFIGS if hasattr(u,'h') else u.l.h.CONFIGS),
           'rank view mismatch')
    anchorfiles={z:list(u.d.paths(c,pl)[0]) for z,pl in plans.items()}
    v.need(all(anchorfiles.values()),'empty anchor files')
    fp=dict(manifest=c.msha,wrapper=v.sha(__file__),
            inventory=v.stat(c.p/'target_inventory.json'),
            anchors={z:[u.b.checked(c.v2,p) for p in paths] for z,paths in anchorfiles.items()})
    mark=c.p/'fast_temporal.json'
    if mark.exists():
        old=v.read(mark);v.need(old['fingerprint']==fp,'temporal triage provenance')
        out=old['blocks']
    else:
        out=[]
        db=v.con(a,c.output/'spill_fast_triage',a.light_memory)
        try:
            for z in plans:
                specs=[x for x in iv['samples'] if x['scenario']==z]
                if not specs:continue
                # Upper bound uses *all* anchor profiles, including those
                # excluded by the frozen reference audit. This is conservative.
                mx=db.execute(f'SELECT max(m1) FROM {v.pq(anchorfiles[z])}').fetchone()[0]
                v.need(mx is not None and int(mx)==mx,'invalid anchor date maximum')
                v.need(len({x['profile'] for x in specs})==1,'scenario profile mismatch')
                rs=v.rows(db,temporal_sql([x['path'] for x in specs],specs[0]['profile'],mx+GAP))
                by={str(Path(x['file']).resolve()):x for x in rs}
                v.need(len(by)==len(rs)==len(specs),'temporal sample count mismatch')
                for sp in specs:
                    x=by[str(Path(sp['path']).resolve())];n=sp['groups']
                    v.need(x['n']==x['ne']==x['dated']==n,'temporal profile/sample grain')
                    out.append(dict(uf='SP',scenario=z,block=sp['name'],groups=n,
                        anchor_max=v.ym(int(mx)),first_comp=v.ym(int(x['m0'])),
                        last_comp=v.ym(int(x['mmax'])),outside_recent=x['outside'],
                        skip_all=bool(x['outside']==n)))
        finally:db.close()
        v.need(sum(x['groups'] for x in out)==iv['eligible'],'triage denominator')
        v.atomic(mark,dict(fingerprint=fp,blocks=out))
    for z in plans:
        rs=[x for x in out if x['scenario']==z]
        v.log('FAST_TEMPORAL',z,'total',sum(x['groups'] for x in rs),'outside',
              sum(x['outside_recent'] for x in rs),'skip_full_blocks',
              sum(x['groups'] for x in rs if x['skip_all']))
    v.save_tsv(a.output/'SP_triagem_temporal.tsv',out)
    c.fast_temporal={x['block']:x for x in out}

def abstain(a,c,sp,pols,reason):
    root=c.p/'blocks'/sp['name'];root.mkdir(parents=True,exist_ok=True,mode=0o700)
    p=root/'predictions.parquet';mark=root/'prediction.json'
    fp=dict(manifest=c.msha,profile=v.stat(sp['profile']),sample=v.stat(sp['path']),policies=pols)
    if v.done(mark,fp):return p
    db=v.con(a,root/'spill_fast_out',a.light_memory)
    try:
        sample=v.pq([sp['path']])
        n,k,nr=db.execute(f'SELECT count(*),count(DISTINCT eid),count(ref) FROM {sample}').fetchone()
        v.need(n==k==nr==sp['groups'],'abstention population mismatch')
        v.need(db.execute(f"SELECT count(*) FROM {sample} WHERE NOT starts_with(ref,'UNLABELLED_V5A:')").fetchone()[0]==0,
               'abstention label contract')
        v.copy(db,p,'SELECT eid,false AS with_candidate,false AS conflict,'+
               ','.join(f'NULL::VARCHAR {x}_ref,NULL::DOUBLE {x}_score,NULL::DOUBLE {x}_margin'
                        for x in ('m','screen','prata'))+' FROM '+sample)
    finally:db.close()
    # Commit with the original prediction schema and manifest.
    v.atomic(mark,dict(fingerprint=fp,files=[v.stat(p)],hotfix_reason=reason))
    v.log('FAST_ABSTAIN',sp['scenario'],sp['name'],sp['groups'],reason)
    v.log('SCORE_DONE',c.uf,sp['name'],sp['groups'])
    return p

def filtered_block(a,c,root,block,sp):
    """Only prune entire episodes, never a competing candidate."""
    folder=root/'fast_pruned';folder.mkdir(parents=True,exist_ok=True,mode=0o700)
    db=v.con(a,folder/'spill',a.light_memory)
    try:
        f,t,features,old=block
        db.execute('CREATE TEMP VIEW full_target AS SELECT * FROM '+v.pq([t])).fetchall()
        n,k=db.execute('SELECT count(*),count(DISTINCT eid) FROM full_target').fetchone()
        v.need(n==k==sp['groups'],'original target grain')
        db.execute('CREATE TEMP TABLE keep AS '+eligible_sql(block)).fetchall()
        nk=db.execute('SELECT count(*) FROM keep').fetchone()[0]
        v.need(0<=nk<=n,'eligible count')
        if nk==n:return block,None,nk
        if nk==0:return None,None,0
        # Retain all original pairs/metadata, including competitors that
        # individually fail the hard rule, to preserve margins and ranks.
        ff,tt,vv=(folder/x for x in ('features.parquet','targets.parquet','v3.parquet'))
        mark=folder/'done.json'
        fp=dict(manifest=c.msha,wrapper=v.sha(__file__),source=[v.stat(x) for x in (f,t,old)])
        if not v.done(mark,fp):
            for dest,src in ((ff,f),(tt,t),(vv,old)):
                v.copy(db,dest,f'SELECT x.* FROM {v.pq([src])} x SEMI JOIN keep USING(eid)')
            v.checkpoint(mark,fp,[ff,tt,vv])
        removed=db.execute('SELECT t.eid,t.truth,t.known,t.unknown_reason,t.cids FROM full_target t ANTI JOIN keep USING(eid)').fetchdf()
        v.need(len(removed)==n-nk,'removed episode count')
        return (ff,tt,features,vv),removed,nk
    finally:db.close()

def append_rejected(u,D,removed,scenario):
    import numpy as np
    import pandas as pd
    removed=removed.copy()
    removed['pcdts']=removed.cids.map(u.s.pcdt_membership)
    removed=removed.drop(columns='cids').assign(scenario=scenario)
    n=len(removed)
    rt=pd.concat([D['t'],removed[D['t'].columns]],ignore_index=True)
    b=D['baseline']
    base=tuple(np.concatenate([x,y]) for x,y in zip(b,
        (np.zeros(n,bool),np.full(n,None,object),np.zeros(n,bool),np.zeros(n,bool))))
    return u.t.make_data(rt,D['c'],D['X'],D['names'],base)

def install():
    original_prepare=v.prepare_targets
    original_infer=v.infer_block
    def prepare(a,c,u,plans,basepaths,fp):
        iv=original_prepare(a,c,u,plans,basepaths,fp)
        if iv is not None and c.uf=='SP':triage(a,c,u,plans,iv)
        return iv

    def infer(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols):
        if c.uf!='SP':return original_infer(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
        start=time.monotonic()
        root=c.p/'blocks'/sp['name']
        v.need(sp['name'] in c.fast_temporal,'missing temporal triage')
        u.t.budget(c)
        if c.fast_temporal[sp['name']]['skip_all']:
            return abstain(a,c,sp,pols,'OUTSIDE_RECENT_WINDOW')
        # Verify the original hard mask on every view before treating an
        # empty candidate matrix as an expected abstention.
        orig_candidate=u.l.candidate_frame
        def candidate(ctx,z,can,rr,cross,schemas,union):
            v.need(z=='CAL','unexpected replay split')
            if all(not u.f.mask_rule(rr[x][z],u.l.h.policy(x,'NEW','ALL',0,0,0,0)).any()
                   for x in u.l.VIEWS):
                raise EmptyHardBlock('NO_HARD_TOP')
            return orig_candidate(ctx,z,can,rr,cross,schemas,union)

        orig_pair=u.g.pair_block;orig_data=u.sp_data
        captured={}
        def pair(*ar,**kw):
            res=orig_pair(*ar,**kw);captured['block']=res
            v.log('FAST_PAIRS_READY',sp['name'],round((time.monotonic()-start)/60,2))
            return res
        def data(ctx,folder,spec,pol,ii,sv,plan,hold,sc,previous):
            v.need(not previous and 'block' in captured,'unexpected SP data context')
            blk,removed,n=filtered_block(a,c,folder,captured['block'],spec)
            v.log('FAST_TRIAGE_BLOCK',spec['name'],'keep',n,'of',spec['groups'])
            if not n:raise EmptyHardBlock('NO_POSSIBLE_HARD_PAIR')
            current=dict(spec)
            if removed is not None:
                current.update(name='FAST_'+spec['name'],groups=n)
            with patch.object(u.g,'pair_block',return_value=blk):
                d=orig_data(ctx,folder,current,pol,ii,sv,plan,hold,sc,previous)
            if removed is not None:d=append_rejected(u,d,removed,spec['scenario'])
            return d
        try:
            with patch.object(u.l,'candidate_frame',side_effect=candidate),patch.object(u.g,'pair_block',side_effect=pair),patch.object(u,'sp_data',side_effect=data):
                p=original_infer(a,c,u,sp,pl,held,side,fr,chain,idx,svd,pols)
            v.log('FAST_BLOCK_MIN',sp['name'],round((time.monotonic()-start)/60,2))
            return p
        except EmptyHardBlock as ex:
            v.need(str(ex) in ('NO_HARD_TOP','NO_POSSIBLE_HARD_PAIR'),'unexpected abstain reason')
            return abstain(a,c,sp,pols,str(ex))
    v.prepare_targets=prepare
    v.infer_block=infer

def selftest():
    import tempfile
    import duckdb
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);db=duckdb.connect()
        try:
            sp=root/'sample.parquet';profile=root/'profile.parquet'
            v.copy(db,sp,"SELECT * FROM (VALUES ('a','UNLABELLED_V5A:a'),('b','UNLABELLED_V5A:b'),('c','UNLABELLED_V5A:c')) AS t(eid,ref)")
            v.copy(db,profile,"SELECT * FROM (VALUES ('a',106),('b',107),('c',100)) AS t(eid,m0)")
            x=v.rows(db,temporal_sql([sp],profile,106))[0]
            v.need(x['n']==x['ne']==x['dated']==3 and x['outside']==1,'temporal boundary')
            f,t,old=(root/x for x in ('features.parquet','targets.parquet','v3.parquet'))
            v.copy(db,f,"SELECT * FROM (VALUES ('a','x',1,6),('a','y',0,9),('b','z',1,7),('c','w',1,2)) AS t(eid,ref,sex_match,gap_months)")
            v.copy(db,t,"SELECT * FROM (VALUES ('a','UNLABELLED_V5A:a',false,'NATURAL',2,2,2,['M050']),('b','UNLABELLED_V5A:b',false,'NATURAL',1,1,1,['M050']),('c','UNLABELLED_V5A:c',false,'NATURAL',65,1,1,['M050'])) AS t(eid,truth,known,unknown_reason,ncand,cep_n,union_n,cids)")
            v.copy(db,old,f'SELECT * FROM {v.pq([f])}')
            a=SimpleNamespace(light_memory='1GB');c=SimpleNamespace(msha='test',p=root,uf='SP')
            spec=dict(name='test',scenario='LATE',groups=3,path=str(sp),profile=str(profile))
            block,removed,n=filtered_block(a,c,root,(f,t,[],old),spec)
            v.need(n==1 and set(removed.eid)=={'b','c'},'episode pruning')
            v.need(db.execute('SELECT count(*) FROM '+v.pq([block[0]])).fetchone()[0]==2,'competitor retained')
            filtered_block(a,c,root,(f,t,[],old),spec)
            pp=abstain(a,c,spec,[],'SELFTEST')
            v.need(db.execute(f'SELECT count(*),count(m_ref),count(screen_ref),count(prata_ref) FROM {v.pq([pp])}').fetchone()==(3,0,0,0),'abstention ledger')
        finally:db.close()
    v.log('SELFTEST_OK V5A SP FAST: boundary, whole-episode pruning, competitor retention, checkpoint and abstention')

def main():
    v.need(v.sha(v.__file__)==PIN,'V5A original file changed')
    if '--self-test' in sys.argv:
        v.selftest();selftest();return
    if '--pack' in sys.argv:
        v.main();return
    install()
    v.main()
    status=v.read(v.ROOT/'pid_v5a_20261226'/'status.json')
    if any(x.get('status')=='FAILED' for x in status.get('models',{}).values()) or status['status']=='V5A_FAILED':
        sys.exit(1)
    if status['status']!='V5A_COMPLETE_EXPERIMENTAL':sys.exit(2)

if __name__=='__main__':main()
