# Synthetic, full worker. No user data or server access.
import os,tempfile,time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np, pandas as pd, duckdb
import suslabx_pid_v5l1_shamam_territorio as m
rng=np.random.default_rng(53); n=180; nknown=60
with tempfile.TemporaryDirectory() as td:
 root=Path(td);pop=root/'pop';prv=root/'old';out=root/'out';bundle=root/'bundle'
 for p in (pop/'raw',prv,out/'private/cache',bundle/'GO/LONG'):p.mkdir(parents=True)
 entries=[]
 with duckdb.connect() as db:
  for yr in range(2000,2027):
   p=pop/'raw'/f'{yr}.parquet'
   db.execute(f"""COPY (SELECT co_municipio,{yr}::INTEGER ano,sx::VARCHAR sexo,lpad(ag::VARCHAR,3,'0') idade,
       (CASE WHEN co_municipio='3106200' THEN 2 ELSE 1 END)::BIGINT populacao
       FROM (VALUES ('3106200'),('5208707')) m(co_municipio),range(1,3) s(sx),range(81) ag(ag))
       TO {m.q(p)} (FORMAT PARQUET)""").fetchall()
   entries.append(dict(year=yr,sha256=m.sha(p),municipalities=2,total=486))
  annual=pop/'populacao_municipal.parquet'
  db.execute(f"""COPY (SELECT co_ibge,ano::INTEGER ano,qt_populacao::BIGINT qt_populacao
   FROM (VALUES ('310620',324),('520870',162)) m(co_ibge,qt_populacao),range(2000,2027) y(ano))
   TO {m.q(annual)} (FORMAT PARQUET)""").fetchall()
  m.atomic(pop/'status.json',dict(status='POP_COMPLETE',edition=m.EDITION,mode='LOCAL',
     start=2000,end=2026,proxy_2026=False,national_totals_verified=True,total_sha256=m.sha(annual),entries=entries))
  def profiles(ids,year):
   nn=len(ids);i=np.arange(nn);ages=20+i%60
   return pd.DataFrame(dict(id=ids,sx=1+i%2,blo=(year-ages)*12,bhi=(year-ages)*12,
      m0=np.full(nn,year*12),m1=np.full(nn,year*12),ne=2,totalne=2,
      first_mun=np.where(i%2==0,'310620','520870'),last_mun=np.where(i%2==0,'310620','520870'),
      first_cnes='3214567',last_cnes='3214567',peso=60.,altura=165.,qty=10.,native_episodes=1))
  def write_table(d,p):
   db.register('fixture_table',d)
   db.execute(f"COPY (SELECT * FROM fixture_table) TO {m.q(p)} (FORMAT PARQUET)").fetchall()
   db.unregister('fixture_table')
  ids=np.array([f'anchor{i:04}' for i in range(1000)])
  folder=bundle/'GO/LONG'
  write_table(profiles(ids,2023),folder/'anchors.parquet')
  data={}
  for k,z in enumerate(m.d.SCENARIOS['LONG']):
   eids=np.array([f'{k}e{i:04}' for i in range(n)])
   known=np.arange(n)<nknown;reason=np.where(known,'KNOWN',np.where(np.arange(n)<2*nknown,'NATURAL','MASKED'))
   truth=np.array([f'unknown{k}-{i}' for i in range(n)],dtype=object)
   truth[known]=ids[k*200:k*200+nknown]
   truth[reason=='MASKED']=ids[k*200+nknown:k*200+2*nknown]
   t=pd.DataFrame(dict(eid=eids,truth=truth,known=known,unknown_reason=reason,
       scenario=z,pcdts=[('TEST_PC',)]*n))
   write_table(profiles(eids,2025),folder/f'targets_{z}.parquet')
   write_table(pd.DataFrame({'id':truth[reason=='MASKED']}),folder/f'mask_{z}.parquet')
   ep=np.repeat(np.arange(n),2);ar=np.tile([900,901],n)
   ar[2*np.arange(nknown)]=np.arange(k*200,k*200+nknown)
   y=known[ep]&(np.arange(2*n)%2==0)
   X=np.column_stack([np.where(y,1.,.1)+rng.normal(0,.01,len(y)),rng.uniform(.1,1,len(y)),rng.uniform(0,1,len(y)),rng.uniform(0,1,len(y))]).astype(np.float32)
   data[z]=dict(t=t,ep=ep,ar=ar,y=y,X=X,names=['CLI_COUNT_OVERLAP','MED_COUNT_OVERLAP','CLI_SVD_COS','ROUTE_SVD32'],base=np.ones(len(ep),bool),gap=np.full(len(ep),20),birth=np.ones(len(ep)),sx=np.ones(len(ep),bool),votes=np.ones(len(ep)),counts=np.full(n,2))
   (prv/f'{z}.json').write_text('{}')
 a=SimpleNamespace(pop=pop,private=out/'private',output=out,cache=out/'private/cache',sex_col=None,age_col=None,male=None,female=None,fixture=True,
   deadline=time.monotonic()+300,start=time.monotonic(),min_free_gib=0,max_rss_gib=999,ml_threads=2,uf='GO',progress={},memory='2GB',sql_threads=2,max_neg=300000)
 def loader(z):
  D=data[z]
  return {name:(value.copy() if hasattr(value,'copy') else value) for name,value in D.items()}
 with patch.object(m.d,'BUNDLE',bundle),patch.object(m.h,'frozen_input',return_value=(loader,{'synthetic':True},prv)):
  m.worker(a)
 assert m.read(out/'status.json')['status']=='V5L_COMPLETE'
 assert m.read(out/'status.json')['experiments_done']==18
 assert m.read(out/'status.json')['cal_completed']==18
 print('FULL_WORKER_OK 18/18 GATE, 18/18 CAL')
