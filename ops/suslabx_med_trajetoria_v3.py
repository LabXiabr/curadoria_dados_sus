#!/usr/bin/env python3
"""MED_TRAJ V3: reuse immutable V2 episodes, fresh held-out target tokens,
selective clinical blocking, recent trajectory features, temporal hard negatives.
Aggregate reports only. No production writes, no person ID assignments."""
import os
for name in ("OMP_NUM_THREADS","OPENBLAS_NUM_THREADS","MKL_NUM_THREADS","NUMEXPR_NUM_THREADS"):
    os.environ[name]="1"
import argparse, fcntl, hashlib, importlib.util, json, math, re, tempfile
from pathlib import Path
from collections import defaultdict
from types import SimpleNamespace

VERSION="med_traj_v3_temporal"
V2_BLOB="c1fb3d03d61eb51a7979dd5259fa9a7dfd29f8e8"
v2_path=Path(__file__).resolve().with_name("suslabx_med_trajetoria_v2.py")
data=v2_path.read_bytes()
if hashlib.sha1(("blob "+str(len(data))+"\0").encode()+data).hexdigest()!=V2_BLOB:
    raise RuntimeError("Pinned V2 module missing or changed")
spec=importlib.util.spec_from_file_location("med_v2",v2_path)
v2=importlib.util.module_from_spec(spec);spec.loader.exec_module(v2)
rq,lit,log,rows,export=v2.rq,v2.lit,v2.log,v2.rows,v2.export
atomic,readj,save_tsv=v2.atomic,v2.readj,v2.save_tsv
phase,commit_task,conn=v2.phase,v2.commit_task,v2.conn
UFS=("GO","SP")
FIT=("FIT_A","FIT_B","FIT_B_GAP","FIT_C","FIT_C_GAP","FIT_C_LONG")
DEVELOP=FIT+("GATE","GATE_GAP","GATE_LONG","CAL","CAL_GAP")
EVAL=("TEST","TEST_GAP","LATE","REAL")
EXTRA={
    "raw_n":"r.raw_n","compatible_n":"r.compatible_n","strong_routes":"r.strong_routes",
    "strong_rarity":"r.strong_rarity","broad_routes":"r.broad_routes","block_tier":"r.tier",
    "last_med_jacc":"J(p.last_meds,t.meds)","last_cid_jacc":"J(p.last_cids,t.cids)",
    "last_mun_jacc":"J(p.last_muns,t.muns)","last_cnes_jacc":"J(p.last_cneses,t.cneses)",
    "last_reg_jacc":"J(p.last_regimens,t.regimens)","last_dose_jacc":"J(p.last_doses,t.dose_patterns)",
    "med_family_jacc":"J(list_distinct(list_transform(p.meds,lambda x: substr(x,1,6))),list_distinct(list_transform(t.meds,lambda x: substr(x,1,6))))",
    "cid_family_jacc":"J(list_distinct(list_transform(p.cids,lambda x: substr(x,1,3))),list_distinct(list_transform(t.cids,lambda x: substr(x,1,3))))",
    "last_qty_diff":"abs(ln(1+greatest(coalesce(p.last_qty,0),0))-ln(1+greatest(coalesce(t.qty,0),0)))",
    "last_duration_diff":"abs(p.last_nm-t.nm)",
    "last_weight_diff":"abs(p.last_peso-t.peso)","last_height_diff":"abs(p.last_altura-t.altura)",
    "last_interval_diff":"abs(t.m0-p.m1-p.last_gap)",
    "history_span":"p.m1-p.first_m","target_lag":"t.m0-{cut}",
    "recent_med_best":"h.med_best","recent_med_mean":"h.med_mean",
    "recent_cid_best":"h.cid_best","recent_reg_matches":"h.reg_matches",
    "recent_dose_matches":"h.dose_matches","recent_med_cid_matches":"h.med_cid_matches",
    "gap_same_reg":"h.gap_reg","gap_same_dose":"h.gap_dose","gap_same_med_cid":"h.gap_med_cid",
    "recent_n":"h.recent_n","recent_cnes_matches":"h.cnes_matches",
    "last_reg_change":"p.last_changes","target_reg_changes":"t.regimen_changes",
}
FEATURES=list(v2.FEATURES)+list(EXTRA)
META=["score","margin","ncand","score_second","hard_tie"]+["top_"+x for x in FEATURES]

def plans():
    # Reuse the exact 16 V2 period artifacts; no new monthly or episode aggregation.
    v=v2.fold_specs();out={}
    for u in UFS:
        def put(z,anchor,target,cut,sample):
            out[z+"_"+u]={"uf":u,"split":z,"anchor":anchor,"target":target,"cut":cut,"sample":sample}
        for z in ("FIT_A","FIT_B","GATE","GATE_GAP","CAL","CAL_GAP","TEST","TEST_GAP","LATE","REAL"):
            d=v[z+"_"+u];sample={"GATE_GAP":"GATE","CAL_GAP":"CAL","TEST_GAP":"TEST"}.get(z,z)
            put(z,d["anchor"],d["target"],d["cut"],sample)
        put("FIT_B_GAP","A_201801_202012","T_202201_202206",202012,"FIT_B")
        for z,anchor,cut in (("FIT_C","A_202007_202306",202306),("FIT_C_GAP","A_201907_202206",202206),("FIT_C_LONG","A_201901_202112",202112),("GATE_LONG","A_201901_202112",202112)):
            put(z,anchor,"T_202307_202312",cut,"GATE" if z=="GATE_LONG" else "FIT_C")
    return out

def source_path(a,period,uf):
    return [a.v2/"private"/f"ep_{period}_{uf}_{i:02d}"/"episodios.parquet" for i in range(v2.EP_SHARDS)]

def audit_path(a,period):
    return [a.v2/"private"/f"audit_{period}_{i:02d}"/"auditoria.parquet" for i in range(v2.AUDIT_SHARDS)]

def previous_targets(a):
    p1=[a.v1/"private"/f"pairs_{z}_{u}"/"targets.parquet" for u in ("GO","PR","SC","SP") for z in ("FIT","CAL","TEST","REAL")]
    p2=[a.v2/"private"/("pairs_"+k)/"targets.parquet" for k in sorted(v2.fold_specs())]
    return p1,p2

def checked_input(p,digest):
    mark=readj(p.parent/"done.json")
    if mark["digest"]!=digest or p.name not in mark["files"] or mark["files"][p.name]!=p.stat().st_size:
        raise RuntimeError("invalid source checkpoint: "+str(p))
    st=p.stat()
    return (str(p),st.st_size,st.st_mtime_ns)

def check_stats(stats):
    for p,size,mtime in stats:
        st=Path(p).stat()
        if (st.st_size,st.st_mtime_ns)!=(size,mtime):
            raise RuntimeError("source changed: "+p)

def cohort(c,temp,p,eps,aud,where,cap,per_group):
    # A token is sampled before its episodes. Fixed cap, at most N episodes per
    # token; same target sample is reused in all temporal scenarios.
    c.execute("CREATE OR REPLACE TEMP VIEW elig AS SELECT e.eid,e.ref FROM "+rq(eps)+" e JOIN "+rq(aud)+" g USING(ref) WHERE g.ok AND "+where)
    salt=lit("v3_group:"+p["sample"]+":"+p["uf"]+":")
    c.execute(f"""CREATE OR REPLACE TEMP TABLE selected_ref AS
      SELECT ref FROM elig GROUP BY ref ORDER BY hash({salt}||ref),ref LIMIT {cap}""")
    n=export(c,temp,f"""SELECT e.eid,e.ref FROM elig e JOIN selected_ref USING(ref)
      QUALIFY row_number() OVER(PARTITION BY e.ref ORDER BY hash('v3_episode:'||e.eid),e.eid)<={per_group}""")
    count=c.execute("SELECT count(*) FROM selected_ref").fetchall()[0][0]
    return {"groups":int(count),"episodes":n}

def reserve(c,temp,a):
    p1,p2=previous_targets(a)
    n=export(c,temp/"seen.parquet","SELECT DISTINCT truth AS ref FROM "+rq(p1+p2)+" WHERE truth IS NOT NULL")
    c.execute("CREATE TEMP VIEW seen AS SELECT * FROM "+rq([temp/"seen.parquet"]))
    report={"previous_labeled_tokens":n,"samples":[]}
    selected=[]
    for u in UFS:
        for z in ("TEST","LATE"):
            p=a.plans[z+"_"+u];dst=temp/f"{z}_{u}.parquet"
            counts=cohort(c,dst,p,source_path(a,p["target"],u),audit_path(a,p["target"]),
               "NOT EXISTS (SELECT 1 FROM seen s WHERE s.ref=e.ref)",a.target_groups,a.per_group)
            report["samples"].append(dict(uf=u,split=z,**counts));selected.append(dst)
    n=export(c,temp/"heldout.parquet","SELECT DISTINCT ref FROM "+rq(selected))
    report["reserved_tokens"]=n
    # Exact anti-join check, not merely different random seed.
    overlap=c.execute("SELECT count(*) FROM "+rq([temp/"heldout.parquet"])+" h JOIN seen USING(ref)").fetchall()[0][0]
    if overlap:raise RuntimeError("holdout intersects earlier labeled targets")
    return report

def dev_sample(c,temp,a,k):
    p=a.plans[k];u=p["uf"];z=p["sample"]
    if z=="REAL":
        src=a.v2/"private"/f"pairs_REAL_{u}"/"targets.parquet"
        n=export(c,temp/"targets.parquet","SELECT DISTINCT eid,NULL::VARCHAR ref FROM "+rq([src]))
        return {"groups":0,"episodes":n}
    c.execute("CREATE TEMP VIEW held AS SELECT * FROM "+rq([a.private/"reserve"/"heldout.parquet"]))
    lo,hi=(0,50) if z.startswith("FIT") else (50,70) if z=="GATE" else (70,100)
    where=f"hash('v3_dev_person:'||e.ref)%100 BETWEEN {lo} AND {hi-1} AND NOT EXISTS (SELECT 1 FROM held h WHERE h.ref=e.ref)"
    return cohort(c,temp/"targets.parquet",p,source_path(a,p["target"],u),audit_path(a,p["target"]),where,a.target_groups,a.per_group)


def audit_cohorts(c,temp,a):
    held=a.private/"reserve"/"heldout.parquet"
    c.execute("CREATE TEMP VIEW held AS SELECT * FROM "+rq([held]))
    c.execute("CREATE TEMP TABLE role_refs(ref VARCHAR,role VARCHAR)")
    for z,role in (("FIT_A","FIT"),("FIT_B","FIT"),("FIT_C","FIT"),("GATE","GATE"),("CAL","CAL")):
        paths=[a.private/f"sample_{z}_{u}"/"targets.parquet" for u in UFS]
        c.execute(f"INSERT INTO role_refs SELECT DISTINCT ref,{lit(role)} FROM {rq(paths)}")
    overlap=c.execute("SELECT count(*) FROM role_refs JOIN held USING(ref)").fetchall()[0][0]
    mixed=c.execute("SELECT count(*) FROM (SELECT ref FROM role_refs GROUP BY ref HAVING count(DISTINCT role)>1)").fetchall()[0][0]
    if overlap or mixed:raise RuntimeError("supervised cohort intersection")
    return {"development_roles":rows(c,"SELECT role,count(DISTINCT ref) tokens FROM role_refs GROUP BY role ORDER BY role"),
            "dev_test_overlap":int(overlap),"cross_role_overlap":int(mixed)}

def sample_path(a,p):
    u,z=p["uf"],p["sample"]
    return a.private/"reserve"/f"{z}_{u}.parquet" if z in ("TEST","LATE") else a.private/f"sample_{z}_{u}"/"targets.parquet"

def composite_keys(table,idcol,expand,restrict):
    # Eight added selective routes. A key is still sex + approximate birth
    # year + clinical/geographic combination; no truth/token as a feature.
    core=f"""SELECT {idcol} id,sx,CAST(floor((blo+bhi)/24.0) AS INTEGER) byear,
       first_mun,last_mun,first_cnes,last_cnes,meds,cids,regimens,dose_patterns,flows
       FROM {table} WHERE sx IN (1,2) AND blo IS NOT NULL AND bhi IS NOT NULL"""
    M="unnest(list_distinct(list_filter([first_mun,last_mun],lambda x: x IS NOT NULL))) t(x)"
    C="unnest(list_distinct(list_filter([first_cnes,last_cnes],lambda x: x IS NOT NULL))) t(x)"
    R="unnest(list_slice(regimens,1,3)) u(y)"
    D="unnest(list_slice(dose_patterns,1,3)) u(y)"
    MED="unnest(list_slice(meds,1,2)) u(y)"
    CID="unnest(list_slice(cids,1,2)) w(z)"
    routes=[
       ("MRG","x||':'||y",M+","+R),("CRG","x||':'||y",C+","+R),
       ("MDO","x||':'||y",M+","+D),("CDO","x||':'||y",C+","+D),
       ("MMC","x||':'||y||':'||z",M+","+MED+","+CID),
       ("CMC","x||':'||y||':'||z",C+","+MED+","+CID),
       ("FCD","x||':'||z","unnest(list_slice(flows,1,3)) t(x),"+CID),
       ("RGD","x||':'||y","unnest(list_slice(regimens,1,3)) t(x),"+D)]
    parts=[f"SELECT id,{lit(r)} rota,sx,byear,{expr} valor FROM src,{j}" for r,expr,j in routes]
    ex="CROSS JOIN (VALUES (-1),(0),(1)) d(delta)" if expand else "CROSS JOIN (VALUES (0)) d(delta)"
    sql=f"""WITH src AS ({core}), k AS ({' UNION ALL '.join(parts)}), expanded AS
      (SELECT id,rota,rota||':'||sx::VARCHAR||':'||(byear+delta)::VARCHAR||':'||valor chave FROM k {ex} WHERE valor IS NOT NULL)
      SELECT DISTINCT id,rota,chave FROM expanded"""
    return sql+(" WHERE chave IN (SELECT chave FROM tk)" if restrict else "")

def keys(table,idcol,expand,restrict=False):
    return "("+v2.keys_sql(table,idcol,expand,restrict)+") UNION ("+composite_keys(table,idcol,expand,restrict)+")"

def overlap(x,y):return f"list_count(list_intersect({x},{y}))"
def jacc(x,y):
    n=overlap(x,y)
    return f"coalesce({n}::DOUBLE/nullif(list_count({x})+list_count({y})-{n},0),0)"
def extra_features(cut):
    out=[]
    for name,val in EXTRA.items():
        # J() placeholders may contain nested function calls. Only the two
        # family expressions need an explicit parser-free construction.
        if name=="med_family_jacc" or name=="cid_family_jacc":
            field,length=("meds",6) if name=="med_family_jacc" else ("cids",3)
            val=jacc(f"list_distinct(list_transform(p.{field},lambda x: substr(x,1,{length})))",
                     f"list_distinct(list_transform(t.{field},lambda x: substr(x,1,{length})))")
        elif val.startswith("J("):
            x,y=val[2:-1].split(",");val=jacc(x,y)
        val=val.replace("{cut}",str(cut))
        out.append(f"coalesce(CAST(({val}) AS DOUBLE),-1.0) AS {name}")
    return ",".join(out)

def candidate(c,temp,a,p,eps,ts,aa,ta,sample,held):
    z=p["split"];u=p["uf"];real=z=="REAL";dev=z in DEVELOP
    for nm,paths in (("ea",eps),("et",ts),("ga",aa),("gt",ta),("v3_sample",[sample]),("v3_held",[held])):
        c.execute(f"CREATE TEMP VIEW {nm} AS SELECT * FROM "+rq(paths))
    # Held-out target people are absent even as development distractors.
    exclude="AND NOT EXISTS (SELECT 1 FROM v3_held h WHERE h.ref=e.ref)" if dev else ""
    c.execute(f"""CREATE TEMP TABLE base_anc AS SELECT e.* FROM ea e JOIN ga g USING(ref)
       WHERE g.ok {exclude}""")
    c.execute("CREATE TEMP TABLE historical_refs AS SELECT DISTINCT ref FROM base_anc")
    mask="TRUE" if real else "NOT (ref IN (SELECT ref FROM v3_sample WHERE ref IS NOT NULL) AND hash('v3_open:'||ref)%5=0)"
    c.execute(f"CREATE TEMP TABLE anc AS SELECT * FROM base_anc WHERE {mask}")
    c.execute("DROP TABLE base_anc")
    c.execute("CREATE TEMP TABLE known_refs AS SELECT DISTINCT ref FROM anc")
    if real:
        c.execute("""CREATE TEMP TABLE tar AS SELECT e.*,false AS known,'REAL' AS unknown_reason
          FROM et e JOIN v3_sample s USING(eid) WHERE e.estado='SEM_REFERENCIA'""")
    else:
        c.execute("""CREATE TEMP TABLE tar AS SELECT e.*,k.ref IS NOT NULL AS known,
            CASE WHEN k.ref IS NOT NULL THEN 'KNOWN' WHEN h.ref IS NOT NULL THEN 'MASKED' ELSE 'NATURAL' END unknown_reason
          FROM et e JOIN v3_sample s ON e.eid=s.eid AND e.ref=s.ref
          LEFT JOIN known_refs k ON e.ref=k.ref LEFT JOIN historical_refs h ON e.ref=h.ref""")
    expected=c.execute("SELECT count(*) FROM v3_sample").fetchall()[0][0]
    actual=c.execute("SELECT count(*) FROM tar").fetchall()[0][0]
    if expected!=actual:raise RuntimeError("sample grain mismatch")
    c.execute("CREATE TEMP TABLE tk AS "+keys("tar","eid",True))
    c.execute("CREATE TEMP TABLE ak AS "+keys("anc","ref",False,True))
    broad="('MC','MD','CD','CM','FR')"
    c.execute(f"""CREATE TEMP TABLE kfreq AS SELECT chave,any_value(rota) rota,count(*)::BIGINT nf
       FROM ak GROUP BY chave HAVING count(*)<=CASE WHEN any_value(rota) IN {broad} THEN {a.broad_freq} ELSE {a.strong_freq} END""")
    c.execute(f"""CREATE TEMP TABLE cand_raw AS SELECT t.id eid,k.id ref,
       count(DISTINCT t.rota)::INTEGER routes,count(DISTINCT t.chave)::INTEGER nkeys,min(f.nf)::BIGINT rarity,
       count(DISTINCT t.rota) FILTER(WHERE t.rota NOT IN {broad})::INTEGER strong_routes,
       count(DISTINCT t.rota) FILTER(WHERE t.rota IN {broad})::INTEGER broad_routes,
       coalesce(min(f.nf) FILTER(WHERE t.rota NOT IN {broad}),999)::BIGINT strong_rarity
       FROM tk t JOIN kfreq f USING(chave) JOIN ak k USING(chave) GROUP BY 1,2""")
    # Explicit coverage of the union before the clinical filter. Never count
    # an unscored/truncated candidate list as unique.
    c.execute("""CREATE TEMP TABLE raw_cov AS SELECT r.eid,count(*)::BIGINT raw_n,
       coalesce(bool_or(r.ref=t.ref),false) in_block FROM cand_raw r JOIN tar t USING(eid) GROUP BY r.eid""")
    c.execute("""CREATE TEMP TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi
       FROM anc WHERE ref IN (SELECT ref FROM cand_raw) GROUP BY ref""")
    c.execute("""CREATE TEMP TABLE compatible AS SELECT r.*,
       greatest(b.blo-t.bhi,t.blo-b.bhi,0) bg
       FROM cand_raw r JOIN bounds b USING(ref) JOIN tar t USING(eid)
       WHERE greatest(b.blo-t.bhi,t.blo-b.bhi,0)<=6""")
    c.execute("""CREATE TEMP TABLE ranks AS WITH q AS
      (SELECT *,CASE WHEN bg<=2 AND (strong_rarity<=32 OR (broad_routes>=3 AND rarity<=16)) THEN 1
                 WHEN strong_routes>0 OR broad_routes>=2 OR rarity<=8 THEN 2 ELSE 3 END tier,
                 count(*) OVER(PARTITION BY eid) compatible_n FROM compatible),
      w AS (SELECT *,min(tier) OVER(PARTITION BY eid) best_tier FROM q),
      selected AS (SELECT * FROM w WHERE tier=best_tier)
      SELECT s.*,c.raw_n,count(*) OVER(PARTITION BY s.eid) ncand,
        row_number() OVER(PARTITION BY s.eid ORDER BY tier,bg,strong_routes DESC,routes DESC,nkeys DESC,rarity,ref) rn
        FROM selected s JOIN raw_cov c USING(eid)""")
    c.execute(f"""CREATE TEMP TABLE seq AS SELECT *,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m,
      row_number() OVER(PARTITION BY ref ORDER BY m1 DESC,eid DESC) recency
      FROM anc WHERE ref IN (SELECT ref FROM ranks WHERE rn<={a.max_candidates})""")
    c.execute(f"""CREATE TEMP TABLE prof AS SELECT ref,count(*)::BIGINT ne,sum(n)::BIGINT n,max(m1) m1,sum(n_am)::BIGINT n_am,
      avg(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_avg,
      stddev_pop(m0-prev_m) FILTER(WHERE m0>=prev_m AND m0-prev_m<=24) gap_sd,
      avg(regimen_changes::DOUBLE/greatest(nm,1)) change_avg,
      min(amin) amin,max(amax) amax,min(age_first) age_first,max(age_last) age_last,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,
      {','.join(v2.list_union(x)+' AS '+x for x in v2.LISTS)},
      last(last_mun ORDER BY m1,eid) FILTER(WHERE last_mun IS NOT NULL) last_mun,
      last(last_cnes ORDER BY m1,eid) FILTER(WHERE last_cnes IS NOT NULL) last_cnes,
      last(last_reg ORDER BY m1,eid) FILTER(WHERE last_reg IS NOT NULL) last_reg,
      last(last_dose ORDER BY m1,eid) FILTER(WHERE last_dose IS NOT NULL) last_dose,
      avg(qty) qty,median(peso) peso,median(altura) altura,min(m0) first_m,
      first(meds ORDER BY recency) last_meds,first(cids ORDER BY recency) last_cids,
      first(muns ORDER BY recency) last_muns,first(cneses ORDER BY recency) last_cneses,
      first(regimens ORDER BY recency) last_regimens,first(dose_patterns ORDER BY recency) last_doses,
      first(nm ORDER BY recency) last_nm,first(qty ORDER BY recency) last_qty,
      first(peso ORDER BY recency) last_peso,first(altura ORDER BY recency) last_altura,
      first(m0-prev_m ORDER BY recency) last_gap,first(regimen_changes ORDER BY recency) last_changes
      FROM seq GROUP BY ref""")
    c.execute(f"""CREATE TEMP TABLE flow AS WITH x AS (SELECT ref,first_mun mun,first_cnes dst,lag(last_cnes) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT mun,src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE mun IS NOT NULL AND src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2,3)
       SELECT *,sum(n) OVER(PARTITION BY mun,src) total FROM v""")
    c.execute("""CREATE TEMP TABLE therapy AS WITH x AS (SELECT ref,first_reg dst,lag(last_reg) OVER(PARTITION BY ref ORDER BY m0,m1,eid) src,
       m0,lag(m1) OVER(PARTITION BY ref ORDER BY m0,m1,eid) prev_m FROM anc), v AS (SELECT src,dst,count(DISTINCT ref)::BIGINT n
       FROM x WHERE src IS NOT NULL AND dst IS NOT NULL AND m0>=prev_m AND m0-prev_m<=12 GROUP BY 1,2)
       SELECT *,sum(n) OVER(PARTITION BY src) total FROM v""")

    c.execute(f"""CREATE TEMP TABLE hist AS WITH x AS
       (SELECT r.eid,r.ref,greatest(t.m0-e.m1,0) gap,
         {jacc('e.meds','t.meds')} med_j,{jacc('e.cids','t.cids')} cid_j,
         {overlap('e.regimens','t.regimens')}>0 reg_ok,
         {overlap('e.dose_patterns','t.dose_patterns')}>0 dose_ok,
         {overlap('e.cneses','t.cneses')}>0 cnes_ok
        FROM ranks r JOIN tar t USING(eid) JOIN seq e ON r.ref=e.ref
        WHERE r.rn<={a.max_candidates} AND e.recency<=4)
       SELECT eid,ref,count(*)::INTEGER recent_n,max(med_j) med_best,avg(med_j) med_mean,max(cid_j) cid_best,
          count(*) FILTER(WHERE reg_ok) reg_matches,count(*) FILTER(WHERE dose_ok) dose_matches,
          count(*) FILTER(WHERE med_j>0 AND cid_j>0) med_cid_matches,count(*) FILTER(WHERE cnes_ok) cnes_matches,
          min(gap) FILTER(WHERE reg_ok) gap_reg,min(gap) FILTER(WHERE dose_ok) gap_dose,
          min(gap) FILTER(WHERE med_j>0 AND cid_j>0) gap_med_cid
       FROM x GROUP BY eid,ref""")
    export(c,temp/"targets.parquet",f"""SELECT t.eid,t.ref truth,t.known,t.unknown_reason,t.ref_modo,t.n,
       coalesce(c.raw_n,0)::BIGINT raw_n,coalesce(c.in_block,false) in_block,
       count(r.ref)::BIGINT ncand,coalesce(bool_or(r.ref=t.ref),false) after_filter,
       coalesce(bool_or(r.ref=t.ref AND r.rn<={a.max_candidates}),false) retained
       FROM tar t LEFT JOIN ranks r USING(eid) LEFT JOIN raw_cov c USING(eid)
       GROUP BY t.eid,t.ref,t.known,t.unknown_reason,t.ref_modo,t.n,c.raw_n,c.in_block""")
    n=export(c,temp/"pairs.parquet",f"""SELECT r.eid,r.ref,(r.ref=t.ref)::INTEGER y,r.rn pre_rank,
       {v2.pair_features()},{extra_features(v2.mi(p['cut']))}
       FROM ranks r JOIN tar t USING(eid) JOIN prof p ON r.ref=p.ref
       JOIN hist h ON r.eid=h.eid AND r.ref=h.ref
       LEFT JOIN flow fl ON fl.mun=t.first_mun AND fl.src=p.last_cnes AND fl.dst=t.first_cnes
       LEFT JOIN therapy th ON th.src=p.last_reg AND th.dst=t.first_reg
       WHERE r.rn<={a.max_candidates}""")
    cov=rows(c,f"""SELECT known,unknown_reason,count(*) episodios,count(DISTINCT truth) grupos,
       coalesce(sum(n),0)::BIGINT registros,count(*) FILTER(WHERE in_block) in_block,
       count(*) FILTER(WHERE after_filter) after_filter,count(*) FILTER(WHERE retained) retained,
       count(*) FILTER(WHERE ncand>0) com_cand,count(*) FILTER(WHERE ncand>{a.max_candidates}) truncados,
       avg(raw_n) media_raw,avg(ncand) media_filtrada FROM {rq([temp/'targets.parquet'])}
       GROUP BY known,unknown_reason ORDER BY known,unknown_reason""")
    counts=rows(c,"SELECT y,count(*) pares FROM "+rq([temp/"pairs.parquet"])+" GROUP BY y ORDER BY y")
    return {"uf":u,"split":z,"pares":n,"cobertura":cov,"classes":counts}

def train_rank(c,temp,a,uf):
    import numpy as np,pandas as pd,joblib
    from sklearn.ensemble import HistGradientBoostingClassifier
    frames=[];details=[]
    features=",".join(FEATURES)
    # Hard negatives: top competing clinically similar people, plus a
    # deterministic random sample of the rest. All positives are kept.
    for z in FIT:
        src=rq([a.private/f"pairs_{z}_{uf}"/"pairs.parquet"])
        pos=c.execute(f"SELECT {features},y FROM {src} WHERE y=1").fetchdf()
        neg=c.execute(f"""SELECT {features},y FROM
           (SELECT *,row_number() OVER(PARTITION BY eid ORDER BY
            last_med_jacc+last_cid_jacc+last_reg_jacc+last_dose_jacc DESC,
            birth_gap,abs(gap_months-3),pre_rank,ref) hard_rn
            FROM {src} WHERE y=0)
            WHERE hard_rn<=6 OR hash('v3_neg:'||eid||ref)%100<3
            ORDER BY CASE WHEN hard_rn<=6 THEN 0 ELSE 1 END,hash('v3_cap:'||eid||ref),eid,ref LIMIT 260000""").fetchdf()
        details.append({"split":z,"positive":len(pos),"negative":len(neg)})
        frames.extend((pos,neg))
    d=pd.concat(frames,ignore_index=True);del frames
    if len(d)==0 or d.y.nunique()<2 or int(d.y.sum())<100:
        return {"fit":False,"classes":details}
    x=d[FEATURES].to_numpy(dtype=np.float32);y=d.y.to_numpy(dtype=np.int8);del d
    # Prevent domination by negatives, preserve examples at long intervals.
    lag=x[:,FEATURES.index("gap_months")]
    w=np.where(y==1,1.,max(.05,min(1.,3*int(y.sum())/max(int((y==0).sum()),1))))
    w=w*np.where(lag>12,1.5,1.)
    model=HistGradientBoostingClassifier(max_iter=220,learning_rate=.06,max_leaf_nodes=31,
        min_samples_leaf=60,l2_regularization=2.,early_stopping=False,random_state=36217)
    model.fit(x,y,sample_weight=w)
    joblib.dump({"model":model,"features":FEATURES},temp/"model.joblib",compress=3)
    return {"fit":True,"classes":details,"features":FEATURES,"rows":len(y)}

def matrix(d):
    import numpy as np
    return d[META].fillna(-1).to_numpy(dtype=np.float32)

def score(c,temp,a,uf,z,with_gate):
    import numpy as np,pandas as pd,joblib
    src=a.private/f"pairs_{z}_{uf}"
    tar=c.execute("SELECT * FROM "+rq([src/"targets.parquet"])).fetchdf()
    d=c.execute("SELECT * FROM "+rq([src/"pairs.parquet"])).fetchdf()
    tar["best_ref"]=pd.Series(pd.NA,index=tar.index,dtype="string")
    tar["rule_ref"]=pd.Series(pd.NA,index=tar.index,dtype="string")
    cols={"score":np.nan,"margin":np.nan,"score_second":np.nan,"hard_tie":np.nan,"gate_score":np.nan}
    cols.update({"top_"+f:np.nan for f in FEATURES})
    tar=pd.concat([tar,pd.DataFrame(cols,index=tar.index)],axis=1)
    if len(d):
        d.attrs["max_candidates"]=a.max_candidates
        rr=d.loc[v2.rule_mask(d)&(d.broad_routes>=3),["eid","ref"]]
        rr=rr.loc[~rr.eid.duplicated(keep=False)].set_index("eid")["ref"]
        tar["rule_ref"]=tar.eid.map(rr).astype("string")
        model_file=a.private/f"rank_{uf}"/"model.joblib"
        if model_file.exists():
            mdl=joblib.load(model_file)["model"]
            pred=np.empty(len(d),dtype=np.float32)
            for i in range(0,len(d),100000):
                sl=slice(i,i+100000);pred[sl]=mdl.predict_proba(d.iloc[sl][FEATURES].to_numpy(dtype=np.float32))[:,1]
            d["score"]=pred
            d=d.sort_values(["eid","score","ref"],ascending=[True,False,True],kind="mergesort")
            top=d.drop_duplicates("eid",keep="first").set_index("eid")
            second=d.loc[d.groupby("eid",sort=False).cumcount()==1].set_index("eid").score
            tar["best_ref"]=tar.eid.map(top.ref).astype("string")
            tar["score"]=tar.eid.map(top.score);tar["score_second"]=tar.eid.map(second).fillna(0.)
            tar["margin"]=tar.score-tar.score_second;tar["hard_tie"]=(tar.margin<.02).astype("float32")
            for f in FEATURES:tar["top_"+f]=tar.eid.map(top[f])
    gate_file=a.private/f"gate_{uf}"/"gate.joblib"
    valid=tar.best_ref.notna()
    if with_gate and gate_file.exists() and valid.any():
        mdl=joblib.load(gate_file)["model"]
        tar.loc[valid,"gate_score"]=mdl.predict_proba(matrix(tar.loc[valid]))[:,1]
    c.register("out_df",tar);export(c,temp/"scores.parquet","SELECT * FROM out_df");c.unregister("out_df")
    return {"uf":uf,"split":z,"episodes":len(tar),"scored":int(valid.sum())}

def train_gate(c,temp,a,uf):
    import numpy as np,joblib
    from sklearn.ensemble import HistGradientBoostingClassifier
    paths=[a.private/f"score_{z}_{uf}"/"scores.parquet" for z in ("GATE","GATE_GAP","GATE_LONG")]
    d=c.execute("SELECT * FROM "+rq(paths)).fetchdf()
    d=d.loc[d.best_ref.notna()&(d.ncand<=a.max_candidates)].copy()
    y=(d.known.astype(bool)&d.best_ref.eq(d.truth)).fillna(False).astype("int8").to_numpy()
    npos=int(y.sum());nneg=len(y)-npos
    if min(npos,nneg)<100:return {"fit":False,"positive":npos,"negative":nneg}
    # Repeated target people in temporal scenarios do not dominate gate fit.
    w=1./d.groupby("truth")["eid"].transform("size").to_numpy(dtype=float)
    w=w/w.mean()
    mdl=HistGradientBoostingClassifier(max_iter=150,learning_rate=.05,max_leaf_nodes=23,
      min_samples_leaf=50,l2_regularization=2.,early_stopping=False,random_state=56731)
    mdl.fit(matrix(d),y,sample_weight=w)
    joblib.dump({"model":mdl,"features":META},temp/"gate.joblib",compress=3)
    return {"fit":True,"positive":npos,"negative":nneg,"features":META}

def accept(d,a,method,t,m):
    # The exact same cap applies even after new blocking. A truncated list is
    # not treated as a complete set. Thresholds are selected on CAL only.
    if method=="REGRA":return d.rule_ref.notna()&(d.ncand<=a.max_candidates)
    col="score" if method=="ML_RANK" else "gate_score"
    return d.best_ref.notna()&(d.ncand<=a.max_candidates)&(d[col]>=t)&(d.margin>=m)

def measure(d,a,method,t,m):
    msk=accept(d,a,method,t,m)
    col="rule_ref" if method=="REGRA" else "best_ref"
    x=v2.metrics(d,msk,col)
    x["gate"]=bool(v2.gate(x,a) and x["precisao"] is not None and x["precisao"]>=a.target_precision)
    return x

METHODS=("REGRA","ML_RANK","ML_GATE")
THRESHOLDS=(.80,.90,.93,.95,.97,.98,.99,.995,.997,.999,.9995,.9999)
MARGINS=(.02,.05,.10,.20,.30,.40)

def freeze(c,temp,a):
    grids=[];policy=[]
    for u in UFS:
        ds={z:c.execute("SELECT * FROM "+rq([a.private/f"score_{z}_{u}"/"scores.parquet"])).fetchdf() for z in ("CAL","CAL_GAP")}
        picks=[]
        for method in METHODS:
            trials=[]
            grid=[(0.,0.)] if method=="REGRA" else [(t,m) for t in THRESHOLDS for m in MARGINS]
            for t,m in grid:
                x=measure(ds["CAL"],a,method,t,m);y=measure(ds["CAL_GAP"],a,method,t,m)
                rec={"uf":u,"metodo":method,"score_min":t,"margem_min":m,
                     "aprovado_cal":bool(x["gate"] and y["gate"]),
                     **{"cal_"+k:v for k,v in x.items()},**{"gap_"+k:v for k,v in y.items()}}
                trials.append(rec);grids.append(rec)
            good=[r for r in trials if r["aprovado_cal"]]
            pick=max(good or trials,key=lambda r:(r["cal_corretos"]+r["gap_corretos"] if good else min(r["cal_ic95_grupo_inf"],r["gap_ic95_grupo_inf"]),r["cal_corretos"],r["gap_corretos"]))
            picks.append(pick)
        good=[r for r in picks if r["aprovado_cal"]]
        win=max(good,key=lambda r:r["cal_corretos"]+r["gap_corretos"]) if good else None
        for r in picks:
            policy.append({k:r[k] for k in ("uf","metodo","score_min","margem_min","aprovado_cal")}|{"selecionado_cal":r is win})
    atomic(temp/"policy.json",policy)
    return {"policy":policy,"grid":grids}

def final_evaluation(c,temp,a):
    policy=readj(a.private/"freeze"/"policy.json")
    tests=[];quality=[];proposals=[];approved=[]
    for u in UFS:
        ds={z:c.execute("SELECT * FROM "+rq([a.private/f"score_{z}_{u}"/"scores.parquet"])).fetchdf() for z in EVAL}
        for p in [r for r in policy if r["uf"]==u]:
            method=p["metodo"];t=p["score_min"];m=p["margem_min"]
            vals={z:measure(ds[z],a,method,t,m) for z in ("TEST","TEST_GAP","LATE")}
            hist=bool(p["selecionado_cal"] and vals["TEST"]["gate"] and vals["TEST_GAP"]["gate"])
            recent=bool(hist and vals["LATE"]["gate"])
            approved.append(p|{"aprovado_historico":hist,"aprovado_recente":recent})
            for z,v in vals.items():
                tests.append(p|{"split":z}|v)
                d=ds[z];col="rule_ref" if method=="REGRA" else "best_ref"
                mask=accept(d,a,method,t,m)
                for typ,sub in d.groupby("unknown_reason"):
                    quality.append({"uf":u,"metodo":method,"split":z,"tipo":str(typ),**v2.metrics(sub,mask.loc[sub.index],col)})
                # Candidate-specific observed lag, not true lag. Diagnostics only.
                buckets=d.top_gap_months.fillna(-1).apply(lambda x:"SEM_CAND" if x<0 else "0_6" if x<=6 else "7_12" if x<=12 else "13_MAIS")
                for typ,sub in d.groupby(buckets):
                    quality.append({"uf":u,"metodo":method,"split":z,"tipo":"GAP_"+typ,**v2.metrics(sub,mask.loc[sub.index],col)})
            d=ds["REAL"];mask=accept(d,a,method,t,m)
            proposals.append(p|{"aprovado_historico":hist,"aprovado_recente":recent,
                "episodios_amostrados":len(d),"registros_amostrados":int(d.n.sum()),
                "candidatos_hipoteticos":int(mask.sum()),"registros_candidatos":int(d.loc[mask,"n"].sum()),"atribuidos":0})
    return {"limiares":approved,"teste_final":tests,"teste_por_tipo":quality,"propostas_reais":proposals,"aplicados":0}

def selftest(a):
    import pandas as pd,numpy as np
    # Exercise the entire new pair path on the same schema as V2 episodes.
    with tempfile.TemporaryDirectory(prefix="med_v3_test_") as folder:
        root=Path(folder);spill=root/"spill";spill.mkdir()
        with conn(a,spill) as c:
            # Force a retained, known reference independent of DuckDB hash version.
            ref=c.execute("SELECT lpad(i::VARCHAR,64,'a') FROM range(1,100) t(i) WHERE hash('v3_open:'||lpad(i::VARCHAR,64,'a'))%5<>0 ORDER BY i LIMIT 1").fetchall()[0][0]
            for name,eid,auth,m in (("anc","a1","1",v2.mi(202306)),("tar","t1","2",v2.mi(202307))):
                d=pd.DataFrame([dict(uf="GO",auth=auth,eid=eid,m0=m-2,m1=m,nm=3,n=6,n_am=3,
                  amin=40,amax=40,age_first=m-2,age_last=m,blo=m-490,bhi=m-480,sx=2,
                  meds=["0601010001","0601010002"],cids=["M059","I10"],muns=["123456"],cneses=["1234567"],
                  rac=["01"],gest=["123456"],flows=["123456:1234567"],regimens=["reg"],dose_patterns=["dose"],
                  first_mun="123456",last_mun="123456",first_cnes="1234567",last_cnes="1234567",
                  first_reg="reg",last_reg="reg",first_dose="dose",last_dose="dose",
                  qty=90.,peso=65.,altura=165.,regimen_changes=0,ap_start_obs=1,ap_end_obs=1,
                  rmin=ref,rmax=ref,conflict=False,anchor_ref=ref,d1=6,d2=0,strict_n=6,del_n=0,sem_ref=0,
                  estado="REF_EXATA_PROVISORIA",ref=ref,ref_modo="ESTRITA_FORMATO_V2")])
                c.register("fixture",d);export(c,root/(name+".parquet"),"SELECT * FROM fixture");c.unregister("fixture")
        for nm in ("anc","tar"):
            d=root/("audit_"+nm);d.mkdir()
            with conn(a,spill) as c:v2.audit(c,d,[root/(nm+".parquet")])
        with conn(a,spill) as c:
            export(c,root/"sample.parquet","SELECT eid,ref FROM "+rq([root/"tar.parquet"]))
            export(c,root/"held.parquet","SELECT NULL::VARCHAR ref WHERE false")
        with conn(a,spill) as c:
            out=root/"pairs";out.mkdir()
            p={"uf":"GO","split":"TEST","cut":202306}
            result=candidate(c,out,a,p,[root/"anc.parquet"],[root/"tar.parquet"],
                [root/"audit_anc"/"auditoria.parquet"],[root/"audit_tar"/"auditoria.parquet"],
                root/"sample.parquet",root/"held.parquet")
            assert sum(r["episodios"] for r in result["cobertura"])==1
            assert result["pares"]==1 and any(x["y"]==1 and x["pares"]==1 for x in result["classes"])
            df=c.execute("SELECT * FROM "+rq([out/"pairs.parquet"])).fetchdf()
            assert set(FEATURES)<=set(df.columns)
        # Verify the compound key construction separately.
        with conn(a,spill) as c:
            d=root/"force";d.mkdir()
            c.execute("CREATE TEMP VIEW xx AS SELECT * FROM "+rq([root/"anc.parquet"]))
            assert c.execute("SELECT count(*) FROM ("+keys("xx","ref",True)+")").fetchall()[0][0]>0
        # Check grouped gate policy and matrix for empty input.
        d=pd.DataFrame({k:pd.Series(dtype="float64") for k in META})
        assert matrix(d).shape==(0,len(META))
        assert v2.wilson(500,500)[0]>.99
    log(f"SELFTEST_OK_V3: blocking, recent trajectory, {len(FEATURES)} pair features, grouped metrics")

def main():
    import duckdb,numpy,pandas,sklearn,joblib
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake-root",default="/dados/abertos/suslabx")
    p.add_argument("--v1-run",default="med_traj_20261211")
    p.add_argument("--v2-run",default="med_traj_v2_go_sp_20261213")
    p.add_argument("--run-id",default="med_traj_v3_go_sp_20261215")
    p.add_argument("--workers",type=int,default=2)
    p.add_argument("--memory",default="8GB");p.add_argument("--fallback-memory",default="16GB")
    p.add_argument("--target-groups",type=int,default=16000)
    p.add_argument("--per-group",type=int,default=2)
    p.add_argument("--broad-freq",type=int,default=48)
    p.add_argument("--strong-freq",type=int,default=64)
    p.add_argument("--max-candidates",type=int,default=96)
    p.add_argument("--target-precision",type=float,default=.99)
    p.add_argument("--max-unknown",type=float,default=.01)
    p.add_argument("--min-groups",type=int,default=400)
    p.add_argument("--self-test",action="store_true");p.add_argument("--plan-only",action="store_true")
    a=p.parse_args();os.umask(0o077)
    if (not 1<=a.workers<=2 or not 1<=a.target_groups<=30000 or not 1<=a.per_group<=3
        or not 1<=a.broad_freq<=128 or not 1<=a.strong_freq<=128 or not 1<=a.max_candidates<=96
        or not .99<=a.target_precision<1 or not 0<a.max_unknown<=.01 or a.min_groups<400
        or not all(re.fullmatch(r"[1-9][0-9]*(GB|MB)",x) for x in (a.memory,a.fallback_memory))):
        p.error("invalid limits or weaker validation")
    if a.self_test:selftest(a);return
    names=[a.v1_run,a.v2_run,a.run_id]
    if len(set(names))!=3 or not all(re.fullmatch(r"[A-Za-z0-9_-]+",x) for x in names):p.error("invalid run IDs")
    root=Path(a.lake_root).resolve(strict=True)/"state"/"identity"
    a.v1=root/a.v1_run;a.v2=root/a.v2_run;a.run=root/a.run_id
    for r in (a.v1,a.v2):
        j=readj(r/"reports"/"final.json")
        if j.get("status")!="FINALIZADO" or j.get("aplicados")!=0:raise RuntimeError("completed unapplied source required")
    a.plans=plans()
    periods=sorted({p[k] for p in a.plans.values() for k in ("anchor","target")})
    p1,p2=previous_targets(a)
    paths1=set(p1);paths2=set(p2)
    for per in periods:
        for u in UFS:paths2.update(source_path(a,per,u))
        paths2.update(audit_path(a,per))
    source_digests=[readj(r/"manifest.json")["digest"] for r in (a.v1,a.v2)]
    stats=[checked_input(x,source_digests[0]) for x in sorted(paths1)]+[checked_input(x,source_digests[1]) for x in sorted(paths2)]
    # The manifest pins code, parameters, dependency versions and exact source
    # checkpoint metadata. Original sources are never modified.
    cfg={"version":VERSION,"code_sha256":v2.sha(Path(__file__)),"v2_module_blob":V2_BLOB,
      "sources":stats,"source_manifests":source_digests,
      "source_final_sha256":[v2.sha(r/"reports"/"final.json") for r in (a.v1,a.v2)],
      "target_groups":a.target_groups,"per_group":a.per_group,"broad_freq":a.broad_freq,"strong_freq":a.strong_freq,
      "max_candidates":a.max_candidates,"target_precision":a.target_precision,"max_unknown":a.max_unknown,"min_groups":a.min_groups,
      "plans":a.plans,"features":FEATURES,"meta":META,"thresholds":THRESHOLDS,"margins":MARGINS,
      "deps":{k:m.__version__ for k,m in (("duckdb",duckdb),("numpy",numpy),("pandas",pandas),("sklearn",sklearn),("joblib",joblib))}}
    a.digest=hashlib.sha256(json.dumps(cfg,sort_keys=True).encode()).hexdigest()
    skeys=[z+"_"+u for u in UFS for z in ("FIT_A","FIT_B","FIT_C","GATE","CAL","REAL")]
    dev=[z+"_"+u for u in UFS for z in DEVELOP];ev=[z+"_"+u for u in UFS for z in EVAL]
    gkeys=[z+"_"+u for u in UFS for z in ("GATE","GATE_GAP","GATE_LONG")]
    calkeys=[z+"_"+u for u in UFS for z in ("CAL","CAL_GAP")]
    total=1+len(skeys)+1+len(dev)+2+len(gkeys)+2+len(calkeys)+1+len(ev)*2+1
    log(f"PLAN {len(stats)} existing inputs verified; {len(periods)} V2 periods; {total} new checkpoints; no native ETL")
    if a.plan_only:return
    selftest(a)
    a.run.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(a.run,0o700)
    a.private=a.run/"private";a.private.mkdir(exist_ok=True,mode=0o700)
    a.report=a.run/"reports";a.report.mkdir(exist_ok=True,mode=0o700)
    with (a.run/".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        manifest=a.run/"manifest.json"
        if manifest.exists() and readj(manifest)["digest"]!=a.digest:raise RuntimeError("configuration changed: new run-id required")
        atomic(manifest,{"digest":a.digest,"config":cfg})
        atomic(a.report/"preflight.json",{"run":a.run_id,"planned_checkpoints":total,"reused_inputs":len(stats),
           "periods":periods,"plans":a.plans,"pair_features":len(FEATURES),"gate_features":len(META)})
        r=commit_task(a,"reserve",lambda c,t:reserve(c,t,a));atomic(a.report/"reserva.json",r)
        log(f"RESERVE_OK tokens={r['reserved_tokens']} prior={r['previous_labeled_tokens']}")
        # Store only aggregate cohort counts. Do not expose held-out performance
        # or alter the predeclared model after examining TEST.
        phase(a,"samples",skeys,lambda k:commit_task(a,"sample_"+k,lambda c,t:dev_sample(c,t,a,k)))
        ca=commit_task(a,"cohort_audit",lambda c,t:audit_cohorts(c,t,a))
        atomic(a.report/"coorte_auditoria.json",ca)
        log("COHORT_DISJOINT_OK")
        held=a.private/"reserve"/"heldout.parquet"
        def pairs(k):
            p=a.plans[k];u=p["uf"];ap=p["anchor"];tp=p["target"]
            return commit_task(a,"pairs_"+k,lambda c,t:candidate(c,t,a,p,source_path(a,ap,u),
               source_path(a,tp,u),audit_path(a,ap),audit_path(a,tp),sample_path(a,p),held))
        pres=phase(a,"pairs_dev",dev,pairs)
        models=phase(a,"rank",list(UFS),lambda u:commit_task(a,"rank_"+u,lambda c,t:train_rank(c,t,a,u)),workers=1)
        def sc(k,gate):
            z,u=k.rsplit("_",1)
            return commit_task(a,"score_"+k,lambda c,t:score(c,t,a,u,z,gate))
        phase(a,"score_gate",gkeys,lambda k:sc(k,False),workers=1)
        gm=phase(a,"gate",list(UFS),lambda u:commit_task(a,"gate_"+u,lambda c,t:train_gate(c,t,a,u)),workers=1)
        atomic(a.report/"modelo.json",{"rank":models,"gate":gm})
        phase(a,"score_cal",calkeys,lambda k:sc(k,True),workers=1)
        frozen=commit_task(a,"freeze",lambda c,t:freeze(c,t,a))
        save_tsv(a.report/"grade_calibracao.tsv",frozen["grid"])
        atomic(a.report/"politica_congelada.json",frozen["policy"])
        log("POLICY_FROZEN; only now generate independent TEST/LATE and REAL pairs")
        check_stats(stats)
        res=phase(a,"pairs_eval",ev,pairs);pres.update(res)
        save_tsv(a.report/"cobertura.tsv",[dict(uf=v["uf"],split=v["split"],**r) for v in pres.values() for r in v["cobertura"]])
        phase(a,"score_eval",ev,lambda k:sc(k,True),workers=1)
        result=commit_task(a,"final_eval",lambda c,t:final_evaluation(c,t,a))
        for k,v in result.items():
            if isinstance(v,list):save_tsv(a.report/(k+".tsv"),v)
        check_stats(stats)
        final={"run_id":a.run_id,"status":"FINALIZADO","aplicados":0,"checkpoints":total,
           "reused_inputs":len(stats),"pair_features":len(FEATURES),"pairs":sum(v["pares"] for v in pres.values()),
           "reserved_tokens":r["reserved_tokens"],"prior_labeled_tokens":r["previous_labeled_tokens"],
           "aprovados_historicos":sum(x["aprovado_historico"] for x in result["limiares"]),
           "aprovados_recentes":sum(x["aprovado_recente"] for x in result["limiares"])}
        atomic(a.report/"final.json",final)
        log(f"FINALIZADO MED_TRAJ V3; historico={final['aprovados_historicos']}/2 recente={final['aprovados_recentes']}/2; nenhum PID atribuido")

if __name__=="__main__":main()
