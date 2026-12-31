#!/usr/bin/env python3
"""Local bequer aggregate-only automatic final decision matrix. No private files."""
import os
os.umask(0o077)
import csv,io,json,re,sys,tarfile
from pathlib import Path
from collections import Counter
def read_json(t,name):
    return json.load(t.extractfile(name))
def read_rows(t,n):
    names=t.getnames()
    if n not in names:n='recente_'+n
    if n not in names:return []
    return list(csv.DictReader(io.TextIOWrapper(t.extractfile(n),encoding='utf-8'),delimiter='\t'))
def write(path,rows):
    if not rows:return
    tmp=path.with_suffix('.tmp')
    with tmp.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]),delimiter='\t',extrasaction='ignore');w.writeheader();w.writerows(rows)
    os.replace(tmp,path)
def main():
    root=Path(sys.argv[1]);run=sys.argv[2]
    assert re.fullmatch(r'[0-9]{8}_[0-9]{6}',run)
    summary={'run_id':run,'production_ready':False,'test_consumed':False,'status':'INCOMPLETE','hosts':{}}
    for host in ('bureta','pipeta'):
        p=root/f'pid_v5h_{host}_{run}_resultados.tar.gz'
        fin=root/f'pid_v5h_{host}_{run}_FIM.txt'
        if not p.exists() or not fin.exists():
            summary['hosts'][host]={'status':'MISSING'};continue
        with tarfile.open(p) as t:
            st=read_json(t,'status.json')
            assert st.get('run_id')==run
            h=dict(status=st['status'],stage=st.get('stage'),exit_ok='executor=0 exportacao=0' in fin.read_text(),status_detail=st)
            if 'audit_status.json' in t.getnames():h['audit']=read_json(t,'audit_status.json')
            summary['hosts'][host]=h
            if host=='pipeta':
                rows=read_rows(t,'janela_pcdt_ano.tsv')
                rows=[r for r in rows if r['ano'] in ('2024','2025','2026') and r['pcdt']!='OUTRO' and int(r['registros'])>=1000]
                for r in rows:
                    r['uso_preliminar']='CANDIDATA_ADMIN_QC' if float(r['pct_iq_admin_obs95'])>=80 else 'CQ_INSUFICIENTE'
                    r['homologacao']='PENDENTE'
                write(root/'coortes_pcdt_janelas.tsv',rows)
                onc=read_rows(t,'janela_cid3_ano.tsv')
                onc=[r for r in onc if r['sub'] in ('AQ','AR') or (r['sub']=='PA' and r['procgrp']=='0304')]
                write(root/'oncologia_cid3_janelas.tsv',onc)
                c=Counter((r['escopo'],r['ano'],r['sub'],r['procgrp'],r['uso_preliminar']) for r in rows)
                summary['coortes']=[dict(escopo=k[0],ano=k[1],sub=k[2],procgrp=k[3],categoria=k[4],coortes=v) for k,v in sorted(c.items())]
    hosts=summary['hosts']
    if all(hosts.get(h,{}).get('status')=='V5H_COMPLETE' and hosts[h].get('exit_ok') for h in ('bureta','pipeta')) and hosts['bureta'].get('audit',{}).get('status')=='AUDIT_COMPLETE':
        summary['status']='EXPERIMENTAL_COMPLETE'
    p=root/'resumo_fila.json';tmp=p.with_suffix('.tmp');tmp.write_text(json.dumps(summary,indent=2,ensure_ascii=False)+'\n');os.replace(tmp,p)
    print('FILA_FINAL',summary['status'],p,flush=True)
if __name__=='__main__':main()
