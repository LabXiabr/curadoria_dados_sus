#!/usr/bin/env python3
"""V4C DEV only. Reuse V4B cache and V3 temporal features. Fit two-stage ranker
and open-set rejector on disjoint FIT and GATE groups, select policy on CAL.
Never select a new TEST, score real unknown patients, or write production PID.
"""
import os
for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[k]='1'
import argparse,fcntl,hashlib,json,math,tempfile
from pathlib import Path
import duckdb,numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
import joblib
import suslabx_pid_v4b_cep as b

B_SHA='fbf127b41c08d6f48e88ba522a7729cfbf2bde7da20eddc68cef34ab918b08ff'
FIT=('FIT_A','FIT_B_GAP','FIT_C','FIT_C_GAP')
GATE=('GATE','GATE_GAP')
CAL=('CAL','CAL_GAP')
EXTRA=('age_residual','renewal_gap_diff','anchor_gap_sd','history_span',
       'last_duration_diff','last_interval_diff','recent_med_best','recent_med_mean',
       'recent_cid_best','recent_reg_matches','recent_dose_matches',
       'recent_med_cid_matches','gap_same_reg','gap_same_dose','gap_same_med_cid',
       'recent_n','recent_cnes_matches','last_reg_change','target_reg_changes',
       'strong_routes','strong_rarity','compatible_n','block_tier')
K=64
ROLES={z:r for r,zs in (('FIT',FIT),('GATE',GATE),('CAL',CAL)) for z in zs}
def need(x,msg):
    if not x:raise RuntimeError(msg)
def stat(p):return b.stat(p)
def checked_v4b(path,plan,cap):
    j=b.read(path/'done.json');fp=j['fingerprint']
    need(fp['plan']==plan and fp['cap']==cap and fp['code_sha256']==B_SHA,'invalid V4B pair manifest '+str(path))
    b.verify(fp['sources'])
    fs=[path/'features.parquet',path/'targets.parquet']
    need(all(stat(f)[1:]==j['files'][f.name] for f in fs),'invalid V4B pair checkpoint '+str(path))
    return (*fs,j['features'])
def cached_months(v4b,u,plans):
    desired=sorted({m for z in plans for p in (z['anchor'],z['target']) for m in b.months(p)})
    side=v4b/'sidecar';result={};keys=set()
    for m in desired:
        p=side/f'{u}_{m}.parquet';j=b.read(side/f'{u}_{m}.json')
        fp=j['fingerprint'];need(fp['code_sha256']==B_SHA and stat(p)[1]==j['size'],'bad CEP checkpoint '+str(p))
        b.verify(fp['sources']);keys.add(fp['key_sha256']);result[m]=p
    need(len(keys)==1,'inconsistent CEP token key')
    return result
def load(c,v3,u,z,files):
    """Only matching candidates are augmented, not an additional blocking route."""
    f,t,base=files
    v=v3/'private'/f'pairs_{z}_{u}'/'pairs.parquet'
    source=b.checked(v3,v)
    rs=c.execute(f"""SELECT f.*,(v.ref IS NOT NULL)::INTEGER v3_present,
       {','.join(f'coalesce(try_cast(v.{k} AS DOUBLE),-1.0) v3_{k}' for k in EXTRA)},
       v.y AS v3_label
       FROM {b.pq([f])} f LEFT JOIN {b.pq([v])} v ON f.eid=v.eid AND f.ref=v.ref""").fetchdf()
    targets=c.execute('SELECT * FROM '+b.pq([t])).fetchdf()
    b.verify([source])
    need(len(rs)==int(targets.union_n.sum()),f'candidate cardinality mismatch {u}/{z}')
    need(not targets.eid.duplicated().any() and targets.truth.notna().all(),'invalid target IDs')
    need(not rs.duplicated(['eid','ref']).any(),'duplicate pair')
    need(not ((rs.base_present==1)&(rs.v3_present!=1)).any(),'base candidate missing in V3')
    need(not ((rs.v3_present==1)&(rs.v3_label!=rs.y)).any(),'label mismatch')
    targets['known']=targets.known.astype(bool)
    expected=rs.ref.eq(rs.eid.map(targets.set_index('eid').truth)) & rs.eid.map(targets.set_index('eid').known).fillna(False)
    need(np.array_equal(rs.y.to_numpy(dtype=bool),expected.to_numpy(dtype=bool)),'pair/target label mismatch')
    return rs.drop(columns='v3_label'),targets,list(base)+['v3_present']+['v3_'+k for k in EXTRA]

def fit_rank(frames,cols):
    # Balance the negative mass per target (keeps hard competitors, including
    # masked/new groups). Gap cases are represented by separate FIT scenarios.
    X=[];Y=[];W=[];summary=[]
    for z,p in frames:
        y=p.y.to_numpy(dtype=np.int8)
        nneg=(1-p.y).groupby(p.eid).transform('sum').to_numpy()
        w=np.where(y==1,1.0,3.0/np.maximum(nneg,1))
        X.append(p[cols].to_numpy(dtype=np.float32));Y.append(y);W.append(w)
        summary.append({'split':z,'pairs':len(y),'positive_pairs':int(y.sum()),'negatives':int((y==0).sum())})
    x=np.concatenate(X);y=np.concatenate(Y);w=np.concatenate(W)
    need(y.sum()>=100 and (y==0).sum()>=100,'insufficient FIT')
    model=HistGradientBoostingClassifier(max_iter=180,learning_rate=.06,max_leaf_nodes=31,min_samples_leaf=50,
        l2_regularization=3.,early_stopping=False,random_state=36220)
    model.fit(x,y,sample_weight=w)
    return model,summary

def target_scores(p,t,cols,model):
    """Ranking and features for an independent episode-level rejector.
    No ground-truth, identifiers, diagnosis or drug codes used as predictors.
    """
    p=p.copy();t=t.copy()
    p['rank_score']=model.predict_proba(p[cols].to_numpy(dtype=np.float32))[:,1] if len(p) else np.empty(0)
    p=p.sort_values(['eid','rank_score','ref'],ascending=[True,False,True])
    p['rank']=p.groupby('eid').cumcount()+1
    top=p[p['rank']==1].set_index('eid')
    runner=p[p['rank']==2].set_index('eid')
    t=t.set_index('eid')
    t['best_ref']=top.ref
    t['score']=top.rank_score
    t['score_second']=runner.rank_score.reindex(t.index).fillna(0.)
    # For single candidate, no artificial second score of zero is interpreted
    # as proof; has_runner is explicit and rejection includes unknown examples.
    t['has_runner']=t.index.isin(runner.index).astype(int)
    t['margin']=t.score-t.score_second
    t['dual_top']=((top.base_present==1)&(top.cep_present==1)).reindex(t.index).fillna(False).astype(int)
    t['cep_birth_top']=((top.cep_overlap_n>0)&(top.birth_gap==0)&(top.sex_match==1)).reindex(t.index).fillna(False).astype(int)
    meta=['score','score_second','margin','has_runner','dual_top','cep_birth_top',
          'ncand','cep_n','union_n','cep_target_n']
    for f in cols:
        name='top_'+f;t[name]=top[f];meta.append(name)
    for f in ('rank_score','birth_gap','birth_center','gap_months','cep_overlap_n','last_meds_j',
              'last_cids_j','last_regimens_j','last_dose_patterns_j','v3_recent_med_best','v3_recent_reg_matches'):
        name='second_'+f;t[name]=runner[f];meta.append(name)
    for s in (.5,.9,.99):
        name='comp_ge_'+str(s);t[name]=(p.rank_score>=s).groupby(p.eid).sum().reindex(t.index).fillna(0);meta.append(name)
    for route in ('base','cep'):
        x=p[p[route+'_present']==1].drop_duplicates('eid').set_index('eid')
        name=route+'_best_score';t[name]=x.rank_score;meta.append(name)
        name=route+'_winner_agrees';t[name]=t.best_ref.eq(x.ref.reindex(t.index)).fillna(False).astype(int);meta.append(name)
    # Numeric missingness as NaN (handled natively by HGB).
    t['top_gap_months']=top.gap_months
    t['top_correct']= (t.best_ref.eq(t.truth)&t.known).fillna(False).astype(int)
    return t.reset_index(),meta,p

def fit_gate(frames,meta):
    g=pd.concat([d.loc[d.best_ref.notna()] for d in frames],ignore_index=True)
    y=g.top_correct.to_numpy(dtype=np.int8)
    need(y.sum()>=100 and (y==0).sum()>=100,'insufficient GATE successes/errors')
    model=HistGradientBoostingClassifier(max_iter=170,learning_rate=.04,max_leaf_nodes=15,min_samples_leaf=70,
        l2_regularization=4.,early_stopping=False,random_state=36221)
    model.fit(g[meta].to_numpy(dtype=np.float32),y)
    return model,{'gate_training_episodes':len(y),'correct_top':int(y.sum()),'incorrect_top':int((y==0).sum())}
def attach_gate(t,meta,model):
    t=t.copy()
    t['rejector_score']=np.nan
    m=t.best_ref.notna()
    if m.any():t.loc[m,'rejector_score']=model.predict_proba(t.loc[m,meta].to_numpy(dtype=np.float32))[:,1]
    return t
def eligible(t,rule):
    m=t.best_ref.notna()&(t.ncand<=K)&(t.cep_n<=K)&(t.union_n<=K)&(t.top_sex_match==1)&(t.margin>1e-9)
    if rule=='DUAL':m &= t.dual_top.eq(1)
    elif rule=='CEP_BIRTH':m &= t.cep_birth_top.eq(1)
    elif rule!='ALL':raise ValueError(rule)
    return m
def policy_mask(t,row):
    return eligible(t,row['rule'])&(t.score>=row['pair_min'])&(t.rejector_score>=row['gate_min'])&(t.margin>=row['margin_min'])
def calibrate(cal,u):
    grid=[]
    for rule in ('ALL','DUAL','CEP_BIRTH'):
      for s in (.80,.95,.99):
       for m in (.02,.10,.30):
        for g in (.80,.90,.95,.97,.98,.99,.995,.997,.999):
            row={'uf':u,'rule':rule,'pair_min':s,'gate_min':g,'margin_min':m}
            rs={z:b.metrics(d,policy_mask(d,row)) for z,d in cal.items()}
            grid.append({**row,'gate_both_dev':all(v['gate_dev'] for v in rs.values()),
                **{z+'_'+k:v for z,v in rs.items() for k,v in v.items()}})
    def qualified(z):
        ok=[r for r in grid if r[z+'_gate_dev']]
        return max(ok,key=lambda r:r[z+'_correct']) if ok else None
    both=[r for r in grid if r['gate_both_dev']]
    # Failure policy for diagnostics only: choose closest by minimum normalized
    # constraints, not as release policy. Counts guard zero-acceptance artifacts.
    def strength(r):
        v=[]
        for z in CAL:
            v.extend([r[z+'_group_ci95_lower']/.99,.01/max(r[z+'_unknown_ci95_upper'],1e-12),
                      r[z+'_accepted_groups']/400,(r[z+'_precision'] or 0)/.99])
        return (min(v),sum(r[z+'_correct'] for z in CAL))
    winner=max(both,key=lambda r:sum(r[z+'_correct'] for z in CAL)) if both else max(grid,key=strength)
    return grid,{'uf':u,'approved_both_dev':bool(both),'policy':winner,'cal_only_best':qualified('CAL'),
      'cal_gap_only_best':qualified('CAL_GAP'),'qualified_grid_rows':len(both),
      'production_authorized':False,'new_independent_test_required':True}
def retrieval(u,z,p,t):
    pos=p[p.y==1]
    known=int(t.known.sum())
    return {'uf':u,'split':z,'episodes':len(t),'known':known,
      'union_correct':int(pos.eid.nunique()),'top64_correct':int(pos[pos['rank']<=64].eid.nunique()),
      'top1_correct':int(t.top_correct.sum()),'top1_recall_known':float(t.top_correct.sum()/known) if known else None,
      'no_candidates':int(t.best_ref.isna().sum()),'truncated_by_counts':int(((t.ncand>K)|(t.cep_n>K)|(t.union_n>K)).sum())}
def diagnostics(u,cal,row):
    out=[]
    for z,d in cal.items():
        accepted=policy_mask(d,row)
        # Observable interval to the selected candidate, not a truth-derived gap.
        bucket=pd.cut(d.top_gap_months,bins=[-np.inf,6,12,18,np.inf],labels=['<=6','7-12','13-18','19+']).astype(str)
        bucket=bucket.where(d.best_ref.notna(),'NO_CANDIDATE')
        for key in sorted(bucket.unique()):
            sub=d.loc[bucket==key]
            if len(sub)>=50:
                out.append({'uf':u,'split':z,'dimension':'WINNER_GAP_MONTHS','level':key,**b.metrics(sub,accepted.loc[sub.index])})
        for reason in sorted(d.unknown_reason.dropna().astype(str).unique()):
            sub=d.loc[d.unknown_reason.astype(str)==reason]
            if len(sub)>=50:out.append({'uf':u,'split':z,'dimension':'SOURCE_STATUS','level':reason,**b.metrics(sub,accepted.loc[sub.index])})
    return out
def selftest():
    # Includes unknown with high pair score, wrong-sex row, tied candidates,
    # incomplete candidate pools. All sample data synthetic.
    cols=['base_present','cep_present','birth_gap','birth_center','sex_match','gap_months','cep_overlap_n',
          'last_meds_j','last_cids_j','last_regimens_j','last_dose_patterns_j','v3_recent_med_best','v3_recent_reg_matches']
    n=600;rows=[];ts=[]
    for i in range(n):
        eid=f'e{i}';truth=f't{i}';known=i<400
        ts.append(dict(eid=eid,truth=truth,known=known,ncand=2,cep_n=2,union_n=2,cep_target_n=1,unknown_reason='KNOWN' if known else 'MASKED'))
        for j in range(2):
            y=int(known and j==0);x={k:1. for k in cols}
            x['base_present']=x['cep_present']=1.;x['birth_gap']=0.;x['gap_months']=4. if known else 15.
            x['last_meds_j']=.9 if y else .1
            rows.append(dict(eid=eid,ref=truth if y else f'f{i}_{j}',y=y,**x))
    p=pd.DataFrame(rows);t=pd.DataFrame(ts)
    rank,_=fit_rank([('FIT_A',p)],cols)
    d,meta,_=target_scores(p,t,cols,rank)
    gate,_=fit_gate([d],meta);d=attach_gate(d,meta,gate)
    need(d.top_correct.sum()==400,'synthetic rank failed')
    need(d.loc[d.known,'rejector_score'].mean()>d.loc[~d.known,'rejector_score'].mean(),'synthetic gate failed')
    row=dict(rule='ALL',pair_min=0,gate_min=0,margin_min=0)
    d.loc[0,'ncand']=65;d.loc[1,'top_sex_match']=0;d.loc[2,'margin']=0
    need(not policy_mask(d,row).iloc[:3].any(),'incomplete/conflicting/tied candidates accepted')
    need(b.metrics(d,d.known)['gate_dev']==False,'400 unknown groups required')
    print('SELFTEST_OK: pair ranking, explicit rejection, strict candidate gate, group-size guard',flush=True)
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--lake-root',default='/dados/abertos/suslabx')
    ap.add_argument('--v2-run',default='med_traj_v2_go_sp_20261213')
    ap.add_argument('--v3-run',default='med_traj_v3_go_sp_20261215')
    ap.add_argument('--v4b-run',default='pid_v4b_dev_20261218')
    ap.add_argument('--output',type=Path)
    ap.add_argument('--uf',nargs='+',choices=b.UFS,default=list(b.UFS))
    ap.add_argument('--new-fit-cap',type=int,default=8000)
    ap.add_argument('--gate-cap',type=int,default=12000)
    ap.add_argument('--memory',default='20GB')
    ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077)
    need(b.sha(b.__file__)==B_SHA,'V4B module checksum mismatch')
    if a.self_test:selftest();return
    if not a.output or not 3000<=a.new_fit_cap<=12000 or not 3000<=a.gate_cap<=16000:ap.error('output required; invalid cap')
    root=Path(a.lake_root)/'state'/'identity';v2=root/a.v2_run;v3=root/a.v3_run;v4b=root/a.v4b_run
    need(a.output.resolve() not in (v2.resolve(),v3.resolve(),v4b.resolve()),'must use new output')
    for p in (v2,v3):
        j=b.read(p/'reports'/'final.json');need(j['status']=='FINALIZADO' and j['aplicados']==0,'source run incomplete/applied')
    j=b.read(v4b/'status.json')
    need(j['status']=='DEV_ONLY_COMPLETE' and j['production_assignments']==0 and not j['new_test_consumed'],'V4B incomplete or incompatible')
    mf=b.read(v4b/'manifest.json')
    need(mf['code']==B_SHA and mf['v2']==b.sha(v2/'manifest.json') and mf['v3']==b.sha(v3/'manifest.json'),'V4B source manifest mismatch')
    plans=b.read(v3/'manifest.json')['config']['plans']
    a.output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.output,0o700)
    with (v4b/'.lock').open('rb') as src_lock,(a.output/'.lock').open('a') as lock:
        fcntl.flock(src_lock,fcntl.LOCK_SH|fcntl.LOCK_NB);fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        dest=a.output/'manifest.json'
        fp={'code':b.sha(__file__),'v4b_code':B_SHA,'v4b_manifest':b.sha(v4b/'manifest.json'),'v4b_status':b.sha(v4b/'status.json'),
            'v2_manifest':mf['v2'],'v3_manifest':mf['v3'],'uf':a.uf,'new_fit_cap':a.new_fit_cap,'gate_cap':a.gate_cap,
            'duckdb':duckdb.__version__,'numpy':np.__version__,'pandas':pd.__version__,'sklearn':__import__('sklearn').__version__}
        if dest.exists():need(b.read(dest)==fp,'configuration changed: choose new output')
        else:b.atomic(dest,fp)
        policies=[];reports=[];all_grid=[];all_diag=[];fit_reports=[]
        for u in a.uf:
            selected={z:plans[z+'_'+u] for z in FIT+GATE+CAL}
            # Only DEV plans and artifacts. No TEST or LATE evaluation path.
            sc=cached_months(v4b,u,selected.values())
            blocks={}
            for z,pl in selected.items():
                if z in b.SPLITS:
                    cap=mf['fit_cap'] if z.startswith('FIT') else mf['cal_cap']
                    blocks[z]=checked_v4b(v4b/(u+'_'+z),pl,cap)
                    print('REUSE',u,z,flush=True)
                else:
                    cap=a.new_fit_cap if z.startswith('FIT') else a.gate_cap
                    blocks[z]=b.prepare(a,v2,v3,pl,sc,a.output/(u+'_'+z),cap)
            c=b.connect(a,a.output/'spill')
            try:
                # Audit actual label-group membership across roles. Never use
                # a reserved TEST as training; only opaque held membership list.
                c.execute('CREATE TEMP TABLE role_refs(ref VARCHAR,role VARCHAR)')
                for z,files in blocks.items():
                    c.execute(f"INSERT INTO role_refs SELECT DISTINCT truth,{b.q(ROLES[z])} FROM {b.pq([files[1]])}").fetchall()
                overlap=c.execute('SELECT count(*) FROM (SELECT ref FROM role_refs GROUP BY ref HAVING count(DISTINCT role)>1)').fetchone()[0]
                held=v3/'private'/'reserve'/'heldout.parquet';b.checked(v3,held)
                h=c.execute(f'SELECT count(*) FROM role_refs x JOIN {b.pq([held])} h USING(ref)').fetchone()[0]
                need(overlap==0 and h==0,'FIT/GATE/CAL or reserved overlap')
                # Group disjointness across GO/SP guaranteed by V3 role assignment
                # and all models are fit separately per UF.
                fit=[];features=None
                for z in FIT:
                    p,t,cols=load(c,v3,u,z,blocks[z])
                    if features is None:features=cols
                    need(features==cols,'feature schema changed')
                    fit.append((z,p));del t
                rank,rr=fit_rank(fit,features);del fit
                print('RANK FIT',u,flush=True)
                g=[];meta=None
                for z in GATE:
                    p,t,cols=load(c,v3,u,z,blocks[z]);need(cols==features,'GATE schema mismatch')
                    d,ml,ps=target_scores(p,t,features,rank)
                    if meta is None:meta=ml
                    need(meta==ml,'meta inconsistency')
                    g.append(d);reports.append(retrieval(u,z,ps,d));del p,t,ps
                reject,gr=fit_gate(g,meta);del g
                print('REJECTOR FIT',u,gr,flush=True)
                cal={}
                for z in CAL:
                    p,t,cols=load(c,v3,u,z,blocks[z]);need(cols==features,'CAL schema mismatch')
                    d,ml,ps=target_scores(p,t,features,rank);need(meta==ml,'CAL meta mismatch')
                    d=attach_gate(d,meta,reject)
                    reports.append(retrieval(u,z,ps,d));cal[z]=d;del p,t,ps
                grid,result=calibrate(cal,u)
                policies.append(result);all_grid.extend(grid);all_diag.extend(diagnostics(u,cal,result['policy']))
                fit_reports.append({'uf':u,'rank_train':rr,**gr,'role_overlap':int(overlap),'held_overlap':int(h)})
                # Save research models only in private state, no per-person results.
                models=a.output/'private_models';models.mkdir(exist_ok=True,mode=0o700)
                tmp=models/f'{u}.joblib.tmp';joblib.dump({'rank':rank,'features':features,'rejector':reject,'meta':meta},tmp,compress=3)
                os.replace(tmp,models/f'{u}.joblib')
                print('CAL',u,json.dumps(result,allow_nan=False),flush=True)
                # Aggregate checkpoint after each UF; on restart cached feature
                # generation is reused, model fits are deterministic and repeated.
                b.save_tsv(a.output/'retrieval.tsv',reports);b.save_tsv(a.output/'grid_dev.tsv',all_grid)
                b.save_tsv(a.output/'diagnostico_dev.tsv',all_diag)
                b.atomic(a.output/'fit_report.json',fit_reports)
                b.atomic(a.output/'progress.json',{'completed_uf':[r['uf'] for r in policies],'policies':policies})
            finally:c.close()
        b.atomic(a.output/'status.json',{'status':'DEV_ONLY_COMPLETE','production_assignments':0,'new_test_consumed':False,
            'policies':policies,'warning':'No production release. Candidate caps are route-specific, not exhaustive identity search. Independent fresh TEST required after policy freeze.'})
        print(a.output/'status.json',flush=True)
if __name__=='__main__':main()
