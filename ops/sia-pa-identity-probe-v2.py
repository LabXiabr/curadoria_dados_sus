#!/usr/bin/env python3
"""Diagnostic PA identity candidates from native immutable Parquet, not an attribution."""
import argparse
import concurrent.futures as cf
import csv
import fcntl
import hashlib
import json
import os
import re
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

VERSION = "sia_identity_probe_v2"
UFS = set("AC AL AM AP BA CE DF ES GO MA MG MS MT PA PB PE PI PR RJ RN RO RR RS SC SE SP TO".split())
APACS = set("AB ABO ACF AD AM AMP AN AQ AR ATD".split())
GROUPS = {"medicamento": ("AM", ("06",)),
          "quimio": ("AQ", ("030402","030403","030404","030405","030406","030407","030408")),
          "radio": ("AR", ("030401","030409"))}
PA_FIELDS = {"pa_proc_id","pa_docorig","pa_autoriz","pa_cmp"}
AP_FIELDS = {"ap_autoriz","ap_cnspcn","ap_cmp"}
CMP = r"(19|20)[0-9]{2}(0[1-9]|1[0-2])"

def mi(s):
    if not re.fullmatch(CMP, str(s)):
        raise ValueError("invalid competence: " + str(s))
    return int(str(s)[:4])*12 + int(str(s)[4:])-1

def ym(m):
    return str(m//12)+f"{m%12+1:02d}"

def lit(v):
    return "'" + str(v).replace("'", "''") + "'"

def paths_sql(xs):
    return "[" + ",".join(lit(x) for x in xs) + "]"

def read_sql(xs):
    return "read_parquet(" + paths_sql(xs) + ", union_by_name=true, hive_partitioning=false)"

def auth_ok(c):
    return f"(coalesce(regexp_full_match({c}, '[0-9]{{1,15}}') AND regexp_matches({c}, '[1-9]'), false))"

def cmp_ok(c):
    return f"coalesce(regexp_full_match({c}, {lit(CMP)}),false)"

def month_expr(c):
    return f"(try_cast(substr({c},1,4) as integer)*12+try_cast(substr({c},5,2) as integer)-1)"

def eligible(alias=""):
    p = alias + "." if alias else ""
    return f"({p}doc in ('P','S') and {auth_ok(p+'auth')} and {cmp_ok(p+'cmp')})"

def valid_raw(c):
    # Native decimal reference only. 99-prefix source values are quarantined, not called legacy.
    return f"(regexp_full_match({c}, '[1-9][0-9]{{14}}') AND left({c},2)<>'99' AND length(replace({c},left({c},1),''))>0)"

def atomic_json(path, value):
    temp = path.with_suffix(path.suffix+".partial")
    temp.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)+"\n", encoding="utf-8")
    os.replace(temp, path)

def connect(memory, temp_dir=None):
    import duckdb
    c = duckdb.connect()
    c.execute("SET threads=1")
    c.execute("SET preserve_insertion_order=false")
    c.execute("SET memory_limit="+lit(memory))
    if temp_dir is not None:
        c.execute("SET temp_directory="+lit(temp_dir))
    return c

def inventory(root, ufs, lo, hi):
    result = defaultdict(list)
    seen = set()
    for f in sorted(root.rglob("*.parquet")):
        if not f.is_file():
            continue
        rel = f.relative_to(root)
        sub = rel.parts[0].upper()
        if sub not in APACS | {"PA"}:
            continue
        parts = dict(x.split("=",1) for x in rel.parts[:-1] if "=" in x)
        uf, comp = parts.get("uf","").upper(), parts.get("competencia","")
        if uf not in UFS or not re.fullmatch(CMP,comp):
            raise ValueError("unexpected partition layout: "+str(rel))
        m=mi(comp)
        if uf not in ufs or not lo-3<=m<=hi+3 or (sub=="PA" and not lo<=m<=hi):
            continue
        key=(sub,uf,m,f.name.lower())
        if key in seen:
            raise ValueError("duplicated DBC across physical sources: "+str(key))
        seen.add(key)
        st=f.stat()
        result[(sub,uf,m)].append((str(f.resolve()),st.st_size,st.st_mtime_ns))
    return result

def classification(c, m, primary):
    # A reference is an opaque source pseudonym, not a nominal CNS number.
    # Keep the raw value in DuckDB only. Translation is a diagnostic, never the join key.
    sql=f"""
    CREATE TEMP TABLE qc AS
    WITH k AS (SELECT DISTINCT auth,cmp FROM p WHERE {eligible()}),
    matches AS (
      SELECT k.auth,k.cmp,count(a.auth) AS matched,
        min(a.raw) AS raw_min,max(a.raw) AS raw_max,
        count(a.raw) FILTER(WHERE a.m={m}) AS exact_file,
        count(a.raw) FILTER(WHERE a.m={m} AND a.cmp=k.cmp) AS exact_cmp,
        count(a.raw) FILTER(WHERE a.m<>{m}) AS window_file,
        count(a.raw) FILTER(WHERE a.m<>{m} AND {cmp_ok('a.cmp')}
           AND abs({month_expr('a.cmp')}-{month_expr('k.cmp')})<=3) AS window_cmp,
        count(a.raw) FILTER(WHERE a.m={m} AND a.cmp=k.cmp AND a.sub={lit(primary)}) AS primary_exact,
        count(a.raw) FILTER(WHERE a.m<>{m} AND a.sub={lit(primary)} AND {cmp_ok('a.cmp')}
           AND abs({month_expr('a.cmp')}-{month_expr('k.cmp')})<=3) AS primary_window
      FROM k LEFT JOIN a ON a.auth=k.auth
      GROUP BY k.auth,k.cmp
    ), enriched AS (
      SELECT *,CASE
       WHEN raw_min IS NULL OR raw_min<>raw_max THEN 'NAO_APLICAVEL'
       WHEN length(raw_min)<>15 THEN 'OUTRO_COMPRIMENTO'
       WHEN length(replace(raw_min,left(raw_min,1),''))=0 THEN 'REPETIDO'
       WHEN regexp_matches(raw_min,'[[:space:][:cntrl:]]') OR contains(raw_min,chr(65533)) THEN 'CARACTERE_PROBLEMATICO'
       WHEN left(raw_min,2)='99' THEN 'PREFIXO99_FONTE'
       WHEN regexp_full_match(raw_min,'[1-9][0-9]{{14}}') THEN 'DECIMAL15'
       WHEN regexp_full_match(raw_min,'0[0-9]{{14}}') THEN 'DECIMAL15_ZERO_INICIAL'
       WHEN regexp_full_match(translate(raw_min,'âäÇüé␡|{{}}~','2698154730'),'[1-9][0-9]{{14}}') THEN 'TEXTO15_TRADUZIVEL'
       ELSE 'TEXTO15_OUTROS' END AS formato,
       CASE WHEN raw_min IS NULL OR raw_min<>raw_max THEN -1 ELSE length(raw_min) END AS comprimento
      FROM matches
    )
    SELECT p.n,
      CASE
       WHEN coalesce(p.doc,'') NOT IN ('P','S') THEN 'NAO_APAC'
       WHEN NOT {auth_ok('p.auth')} THEN 'AUTORIZ_INVALIDA'
       WHEN NOT {cmp_ok('p.cmp')} THEN 'COMP_PA_INVALIDA'
       WHEN coalesce(x.matched,0)=0 THEN 'SEM_APAC_OBSERVADA'
       WHEN x.raw_min IS NULL THEN 'APAC_SEM_CNSPCN'
       WHEN x.raw_min<>x.raw_max THEN 'CONFLITO_CNSPCN'
       WHEN x.formato NOT IN ('DECIMAL15','DECIMAL15_ZERO_INICIAL','TEXTO15_TRADUZIVEL','TEXTO15_OUTROS') THEN 'FORMATO_EM_REVISAO'
       WHEN x.exact_cmp>0 THEN 'CANDIDATO_EXATO'
       WHEN x.exact_file>0 THEN 'EXATO_ARQUIVO_CMP_DIVERGENTE'
       WHEN x.window_cmp>0 THEN 'CANDIDATO_JANELA'
       ELSE 'COMP_DIVERGENTE' END AS situacao,
      CASE WHEN {eligible('p')} AND x.raw_min=x.raw_max THEN x.formato ELSE 'NAO_APLICAVEL' END AS formato,
      CASE WHEN {eligible('p')} AND x.raw_min=x.raw_max THEN x.comprimento ELSE -1 END AS comprimento,
      CASE WHEN NOT {eligible('p')} OR x.raw_min IS NULL OR x.raw_min<>x.raw_max THEN 'NAO_APLICAVEL'
           WHEN x.exact_cmp>0 THEN 'EXATO_CMP'
           WHEN x.exact_file>0 THEN 'EXATO_ARQUIVO'
           WHEN x.window_cmp>0 THEN 'JANELA_CMP'
           WHEN x.window_file>0 THEN 'JANELA_ARQUIVO'
           ELSE 'SEM_EVIDENCIA' END AS temporal,
      CASE WHEN NOT {eligible('p')} OR x.raw_min IS NULL OR x.raw_min<>x.raw_max THEN 'NAO_APLICAVEL'
           WHEN x.exact_cmp>0 THEN CASE WHEN x.primary_exact>0 THEN 'PRIMARIA' ELSE 'OUTRA_APAC' END
           WHEN x.exact_file>0 THEN 'EM_REVISAO'
           WHEN x.window_cmp>0 THEN CASE WHEN x.primary_window>0 THEN 'PRIMARIA' ELSE 'OUTRA_APAC' END
           ELSE 'EM_REVISAO' END AS familia
    FROM p LEFT JOIN enriched x ON x.auth=p.auth AND x.cmp=p.cmp
    """
    c.execute(sql)
    status=dict(c.execute("SELECT situacao,sum(n)::BIGINT FROM qc GROUP BY situacao ORDER BY situacao").fetchall())
    profile=[dict(zip(("formato","comprimento","temporal","familia","registros"),row))
             for row in c.execute("""SELECT formato,comprimento,temporal,familia,sum(n)::BIGINT
                FROM qc WHERE formato<>'NAO_APLICAVEL' GROUP BY ALL ORDER BY 1,2,3,4""").fetchall()]
    return status,profile

def selftest(memory):
    with connect(memory) as c:
        c.execute("CREATE TABLE p(doc VARCHAR, auth VARCHAR, cmp VARCHAR, n BIGINT)")
        c.execute("CREATE TABLE a(auth VARCHAR, cmp VARCHAR, raw VARCHAR, m INT, sub VARCHAR)")
        m=mi("202601")
        assert ym(m-1)=="202512"
        c.executemany("INSERT INTO p VALUES (?,?,?,?)",[
          ("P","1","202601",2),("S","2","202601",3),("P","3","202601",4),
          ("P","4","202601",5),("C","1","202601",6),("P","000","202601",7),
          ("P","5","202601",8),("P","6","202601",9),("P","7","202601",10),
          ("P","8","202601",11),("P","9","bad",12),("P","10","202601",13),
          ("P","11","202601",14),("P","12","202601",15),("P","13","202601",16)])
        x,y,z="123456789012345","234567890123456","1â3456789012345"
        c.executemany("INSERT INTO a VALUES (?,?,?,?,?)",[
          ("1","202601",x,m,"AM"),("1","202601",x,m,"AN"),
          ("2","202512",z,m-1,"AM"),
          ("3","202601",x,m,"AM"),("3","202602",y,m+1,"AM"),
          ("4","202601",None,m,"AM"),("5","202601","bad",m,"AM"),
          ("6","202401",x,m,"AM"),("8","202601","991234567890123",m,"AM"),
          ("10","202601",z,m,"AN"),("11","202601","0"+x[1:],m,"AM"),
          ("12","202512",x,m-1,"AN"),("13","202601","a"*15,m,"AM")])
        expected={"CANDIDATO_EXATO":29,"CANDIDATO_JANELA":18,"CONFLITO_CNSPCN":4,
          "APAC_SEM_CNSPCN":5,"NAO_APAC":6,"AUTORIZ_INVALIDA":7,
          "FORMATO_EM_REVISAO":35,"EXATO_ARQUIVO_CMP_DIVERGENTE":9,
          "SEM_APAC_OBSERVADA":10,"COMP_PA_INVALIDA":12}
        actual,profile=classification(c,m,"AM")
        if actual!=expected:
            raise RuntimeError("SELFTEST failed: "+str(actual))
        assert sum(r["registros"] for r in profile)==sum(expected[k] for k in
            ("CANDIDATO_EXATO","CANDIDATO_JANELA","FORMATO_EM_REVISAO","EXATO_ARQUIVO_CMP_DIVERGENTE"))
        assert any(r["formato"]=="TEXTO15_TRADUZIVEL" and r["familia"]=="OUTRA_APAC" for r in profile)
    print("SELFTEST_OK: opaque pseudonym, translation profile, temporal conflict, exact CMP, zero prefix and other APAC",flush=True)

def schema(c, path):
    return {row[0].lower() for row in c.execute("DESCRIBE SELECT * FROM "+read_sql([path])).fetchall()}

def check_stats(files):
    for path,size,mtime in files:
        st=Path(path).stat()
        if (st.st_size,st.st_mtime_ns)!=(size,mtime):
            raise RuntimeError("input changed during run: "+path)

def block(args, inv, uf, m, work):
    primary,prefixes=GROUPS[args.group]
    pa=inv[("PA",uf,m)]
    ap=[(sub,mm,files) for (sub,u,mm),files in sorted(inv.items())
        if sub in APACS and u==uf and abs(mm-m)<=3]
    inputs=pa+[f for _,_,files in ap for f in files]
    check_stats(inputs)
    with tempfile.TemporaryDirectory(prefix=f'{uf}_{ym(m)}_',dir=work) as spill, connect(args.memory,spill) as c:
        pp=[]
        for path,_,_ in pa:
            missing=PA_FIELDS-schema(c,path)
            if missing:
                raise RuntimeError("PA native fields missing: "+str(sorted(missing))+" in "+path)
            pp.append(path)
        prefix=" OR ".join("left(proc,"+str(len(p))+")="+lit(p) for p in prefixes)
        c.execute(f"""
        CREATE TEMP TABLE p AS
        SELECT doc,auth,cmp,count(*)::BIGINT n FROM (
          SELECT upper(trim(cast(pa_docorig as varchar))) doc,
            trim(cast(pa_autoriz as varchar)) auth,
            trim(cast(pa_cmp as varchar)) cmp,
            CASE WHEN regexp_full_match(trim(cast(pa_proc_id as varchar)), '[0-9]{{1,10}}')
              THEN lpad(trim(cast(pa_proc_id as varchar)),10,'0') END proc
          FROM {read_sql(pp)}
        ) WHERE {prefix} GROUP BY doc,auth,cmp
        """)
        union=[]
        source_types=defaultdict(int)
        rejected=0
        observed=set()
        primary_months=set()
        for sub,mm,files in ap:
            supported=[]
            for path,_,_ in files:
                fields={r[0].lower():r[1] for r in c.execute("DESCRIBE SELECT * FROM "+read_sql([path])).fetchall()}
                if AP_FIELDS<=fields.keys():
                    supported.append(path)
                    source_types[fields["ap_cnspcn"]]+=1
                else:
                    rejected+=1
            if not supported:
                continue
            observed.add((sub,mm))
            if sub==primary:
                primary_months.add(mm)
            union.append(f"""
            SELECT auth,cmp,CASE WHEN raw='' OR regexp_full_match(raw,'0+') THEN NULL ELSE raw END raw,
                   {mm} m,{lit(sub)} sub FROM (
             SELECT trim(cast(ap_autoriz as varchar)) auth,trim(cast(ap_cmp as varchar)) cmp,
                    trim(cast(ap_cnspcn as varchar)) raw
             FROM {read_sql(supported)}
            ) WHERE {auth_ok('auth')} AND auth IN (SELECT auth FROM p WHERE {eligible()})
            """)
        # Bound the working set: insert each family/month separately; min/max are duplicate invariant.
        c.execute("CREATE TEMP TABLE a(auth VARCHAR,cmp VARCHAR,raw VARCHAR,m INT,sub VARCHAR)")
        for fragment in union:
            c.execute("INSERT INTO a SELECT DISTINCT * FROM ("+fragment+")")
        result,profile=classification(c,m,primary)
        total=c.execute("SELECT coalesce(sum(n),0)::BIGINT FROM p").fetchone()[0]
        if sum(result.values())!=total:
            raise RuntimeError("grain reconciliation failed")
    check_stats(inputs)
    return {"uf":uf,"competencia":ym(m),"grupo":args.group,"registros":total,
            "pa_files":len(pa),"apac_files":len(inputs)-len(pa),"apac_files_without_fields":rejected,
            "observed_family_months":len(observed),"primary_months":len(primary_months),
            "source_scope":"LOCAL_UNVERIFIED","situacoes":result,
            "perfil_formato":profile,"tipos_cnspcn":dict(source_types)}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root",default="/dados/abertos/suslabx")
    parser.add_argument("--input-root",required=False)
    parser.add_argument("--run-id")
    parser.add_argument("--group",choices=GROUPS,default="medicamento")
    parser.add_argument("--ufs",default="GO,PR,SC,SP")
    parser.add_argument("--from",dest="start",default="202401")
    parser.add_argument("--to",dest="end",default="202611")
    parser.add_argument("--workers",type=int,default=4)
    parser.add_argument("--memory",default="2GB")
    parser.add_argument("--execute",action="store_true",help="scan candidates; never apply identities")
    parser.add_argument("--self-test",action="store_true")
    args=parser.parse_args()
    os.umask(0o077)
    if not re.fullmatch(r"[1-9][0-9]*(MB|GB)",args.memory):
        parser.error("invalid per-worker memory limit")
    selftest(args.memory)
    if args.self_test:
        return
    if not args.input_root or not args.run_id or not re.fullmatch(r"[a-zA-Z0-9_-]+",args.run_id):
        parser.error("--input-root and valid --run-id required")
    ufs=set(args.ufs.upper().split(","))
    lo,hi=mi(args.start),mi(args.end)
    if not ufs or not ufs<=UFS or lo>hi or not 1<=args.workers<=4:
        parser.error("invalid UF, period or worker count (1..4)")
    root=Path(args.input_root).resolve(strict=True)
    lake=Path(args.lake_root).resolve(strict=True)
    if root.name!="200801_" or not root.is_relative_to(lake):
        parser.error("explicit native SIA series 200801_ under lake required")
    if not (root.is_relative_to(lake/"bronze") or root.is_relative_to(lake/"staging"/"psql_snapshot")):
        parser.error("use only native bronze or staging PostgreSQL snapshot, never Silver")
    run=lake/"state"/"identity"/args.run_id
    run.mkdir(parents=True,exist_ok=True)
    with (run/".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        inv=inventory(root,ufs,lo,hi)
        planned=[(u,m) for (sub,u,m) in sorted(inv) if sub=="PA"]
        if not planned:
            raise RuntimeError("no PA files in scope")
        files=[(sub,u,ym(m),str(Path(path).relative_to(root)),size,mtime)
               for (sub,u,m),entries in sorted(inv.items()) for path,size,mtime in entries]
        import duckdb
        config={"version":VERSION,"script_sha256":hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                "duckdb":duckdb.__version__,"python":sys.version.split()[0],
                "root":str(root),"group":args.group,"ufs":sorted(ufs),
                "from":args.start,"to":args.end,"files":files}
        digest=hashlib.sha256(json.dumps(config,sort_keys=True).encode()).hexdigest()
        manifest=run/"manifest.json"
        if manifest.exists() and json.loads(manifest.read_text())["digest"]!=digest:
            raise RuntimeError("manifest changed: new run-id required")
        atomic_json(manifest,{"digest":digest,"config":config})
        expected={(u,m) for u in ufs for m in range(lo,hi+1)}
        missing=expected-set(planned)
        plan=run/"plan.tsv"
        with plan.open("w",newline="") as f:
            w=csv.writer(f,delimiter="\t")
            w.writerow(["uf","competencia","pa_files","apac_files_window","status"])
            for u,m in sorted(expected):
                n=len(inv.get(("PA",u,m),[]))
                a=sum(len(v) for (s,uu,mm),v in inv.items() if s in APACS and uu==u and abs(mm-m)<=3)
                w.writerow([u,ym(m),n,a,"OBSERVED" if n else "MISSING_PA"])
        print(f"PLAN blocks={len(planned)} missing_pa={len(missing)} files={len(files)} run={run}",flush=True)
        results={}
        def checkpoint(u,m):
            return run/f"{u}_{ym(m)}.json"
        for u,m in planned:
            cp=checkpoint(u,m)
            if cp.exists():
                value=json.loads(cp.read_text())
                if value.pop("manifest_digest",None)!=digest:
                    raise RuntimeError("checkpoint manifest mismatch")
                results[(u,m)]=value
        def report():
            atomic_json(run/"qc.json",{"version":VERSION,"run_id":args.run_id,"group":args.group,
                "from":args.start,"to":args.end,"planned":len(planned),
                "completed":len(results),"missing_pa":len(missing),"applied":0,
                "source_scope":"LOCAL_UNVERIFIED","blocks":[results[k] for k in sorted(results)]})
        report()
        if not args.execute:
            return
        todo=[(u,m) for u,m in planned if (u,m) not in results]
        work=run/"work"
        work.mkdir(exist_ok=True)
        iterator=iter(todo)
        with cf.ThreadPoolExecutor(max_workers=args.workers) as pool:
            jobs={}
            def submit():
                key=next(iterator,None)
                if key is not None:
                    u,m=key
                    jobs[pool.submit(block,args,inv,u,m,work)]=key
            for _ in range(args.workers):
                submit()
            while jobs:
                finished,_=cf.wait(jobs,return_when=cf.FIRST_COMPLETED)
                for future in finished:
                    u,m=jobs.pop(future)
                    value=future.result()
                    atomic_json(checkpoint(u,m),dict(value,manifest_digest=digest))
                    results[(u,m)]=value
                    report()
                    print(f"DONE {u}/{ym(m)} {len(results)}/{len(planned)} rows={value['registros']}",flush=True)
                for _ in finished:
                    submit()
        print("FINALIZADO QC SIA PA; candidates only, no identity assigned",flush=True)

if __name__=="__main__":
    main()
