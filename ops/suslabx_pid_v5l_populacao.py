#!/usr/bin/env python3
"""V5L: SUSLabX / local POPSVS demographic reference, immutable input snapshots.

No patient data, production writes, database access or model training.
Municipal totals use the sum contract of the supplied public dataset.
Local editions can supply 2026 directly; a 2025 proxy is optional for old editions.
"""
import argparse
import csv
import hashlib
import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

BASE = "https://dados.labx.ia.br/files/suslabx/silver/reference/populacao_idade_sexo/"
FIRST, LAST = 2008, 2025
LOCAL_LAST = 2026
POPSVS_EDITION = "POPSVS-candidata-20270102"
# National totals of the local candidate edition, supplied by the project owner.
POPSVS_TOTALS = dict(zip(range(2000, 2027), [
    174695935,177003743,179228254,181377654,183469593,185518369,
    187535030,189458827,191335196,193174036,194749329,196158610,
    197670620,199226702,200811131,202403642,203871925,205211557,
    206529038,207900099,209164889,210103642,210862983,211695158,
    212583750,213421037,214211951,
]))
# Comparison baseline supplied by the project owner (PSQL, municipality 310620).
BH = dict(zip(range(2000, 2026), [
    2305782,2328977,2348522,2365160,2380476,2394129,2406286,2417113,
    2426317, 2434833, 2438514, 2439161, 2440915, 2443219,
    2444982, 2446849, 2448259, 2448015, 2447508, 2446077,
    2444394, 2439097, 2433804, 2433076, 2416339, 2415872,
]))

def need(ok, message):
    if not ok:
        raise RuntimeError(message)

def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(2**20), b""):
            h.update(chunk)
    return h.hexdigest()

def q(value):
    return "'" + str(value).replace("'", "''") + "'"

def ident(value):
    return '"' + value.replace('"', '""') + '"'

def atomic_json(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    os.replace(temp, path)

def copy(db, query, path):
    tmp = path.with_suffix(".tmp.parquet")
    db.execute(f"COPY ({query}) TO {q(tmp)} (FORMAT PARQUET, COMPRESSION ZSTD)")
    os.replace(tmp, path)

def inspect(db, path, year):
    src = f"read_parquet({q(path)}, hive_partitioning=false)"
    schema = db.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    cols = [s[0] for s in schema]
    need({"co_municipio", "ano", "populacao"} <= set(cols), "source schema")
    n, invalid, other_years, invalid_pop, distinct_full, distinct6 = db.execute(f"""
        SELECT count(*),
        count(*) FILTER (WHERE co_municipio IS NULL OR
          NOT regexp_full_match(trim(co_municipio::VARCHAR), '[0-9]{{6,7}}')),
        count(*) FILTER (WHERE ano IS NULL OR try_cast(ano AS INTEGER) IS DISTINCT FROM {year}),
        count(*) FILTER (WHERE try_cast(populacao AS DOUBLE) IS NULL OR
          NOT isfinite(try_cast(populacao AS DOUBLE)) OR
          try_cast(populacao AS DOUBLE)<0 OR
          try_cast(populacao AS DOUBLE)<>floor(try_cast(populacao AS DOUBLE))),
        count(DISTINCT trim(co_municipio::VARCHAR)),
        count(DISTINCT left(trim(co_municipio::VARCHAR),6))
        FROM {src}""").fetchone()
    need(n > 0 and invalid == other_years == invalid_pop == 0, f"invalid data: {year}")
    need(distinct_full == distinct6, f"ambiguous six-digit normalization: {year}")
    dims = [c for c in cols if c != "populacao"]
    keys = ",".join(ident(c) for c in dims)
    uniq = db.execute(f"SELECT count(*) FROM (SELECT DISTINCT {keys} FROM {src})").fetchone()[0]
    need(uniq == n, f"duplicate demographic grain: {year}")
    annual = f"""SELECT left(trim(co_municipio::VARCHAR),6) co_ibge,
        {year}::INTEGER ano, sum(populacao::BIGINT)::BIGINT qt_populacao,
        {year}::INTEGER ano_fonte, false populacao_proxy
        FROM {src} GROUP BY 1"""
    checks = db.execute(f"""SELECT count(*),sum(qt_populacao),min(qt_populacao),
                            count(*) FILTER (WHERE qt_populacao=0)
                            FROM ({annual})""").fetchone()
    need(checks[0] == distinct6 and checks[1]>0 and checks[2]>=0, f"invalid annual total: {year}")
    # Numeric age/sex encodings are not guessed. Preserve their original grain.
    # Inspect small dimension domains for safe later stratification.
    domains = {}
    for c in dims:
        if c in ("co_municipio", "ano"):
            continue
        name = ident(c)
        k = db.execute(f"SELECT count(DISTINCT {name}) FROM {src}").fetchone()[0]
        if k <= 150:
            values = db.execute(f"SELECT DISTINCT {name}::VARCHAR FROM {src} ORDER BY 1").fetchall()
            domains[c] = [v[0] for v in values]
    bh = db.execute(f"SELECT qt_populacao FROM ({annual}) WHERE co_ibge='310620'").fetchone()
    need(bh is not None, f"Belo Horizonte missing: {year}")
    return annual, dict(year=year, rows=n, municipalities=checks[0], total=checks[1],
        bh=bh[0], zero_population=checks[3],schema=[list(s[:2]) for s in schema], domains=domains)

def local_file(root, year):
    choices = [root/f"ano={year}"/"part-000.parquet", root/f"{year}.parquet"]
    found = [p for p in choices if p.is_file()]
    need(len(found)==1, f"missing or ambiguous local partition: {year}")
    return found[0]

def build(out, start, end, local=None, proxy=False, edition=None):
    out.mkdir(parents=True, exist_ok=True)
    raw = out / "raw"
    raw.mkdir(exist_ok=True)
    aggregates = out / "annual"
    aggregates.mkdir(exist_ok=True)
    entries = []
    edition = edition or ("LOCAL_UNSPECIFIED" if local is not None else "SUSLABX-HTTP-2000-2025")
    lineage = dict(edition=edition, mode="LOCAL" if local is not None else "HTTP",
                   start=start,end=end,proxy_2026=proxy)
    binding=out/"source_lineage.json"
    if binding.exists():
        need(json.loads(binding.read_text())==lineage,"output already bound to a different edition or interval")
    else:
        need(not any(raw.glob("*.json")),"old unbound receipts: use a new output directory")
        atomic_json(binding,lineage)
    status_file=out/"status.json"
    atomic_json(status_file,dict(status="POP_RUNNING",**lineage,completed=0))
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='3GB'")
        for year in range(start, end + 1):
            src = raw / f"{year}.parquet"
            receipt = raw / f"{year}.json"
            origin = local_file(local,year) if local is not None else None
            source = (f"{BASE}ano={year}/part-000.parquet" if origin is None else
                      str(origin.relative_to(local)))
            if receipt.exists():
                r = json.loads(receipt.read_text())
                need(src.is_file() and sha(src) == r["sha256"] and r["source"] == source,
                     f"raw snapshot changed: {year}")
                if origin is not None:
                    need(sha(origin)==r["sha256"],f"local source changed: {year}")
            else:
                tmp = src.with_suffix(".incoming")
                if local is None:
                    subprocess.run(["curl", "-fsSL", "--retry", "3", "--max-time", "180",
                                    "-o", str(tmp), source], check=True)
                else:
                    import shutil
                    shutil.copyfile(origin, tmp)
                _, info=inspect(db, tmp, year)
                if edition==POPSVS_EDITION:
                    need(info["total"]==POPSVS_TOTALS[year],f"POPSVS national total mismatch: {year}")
                h = sha(tmp)
                os.replace(tmp, src)
                atomic_json(receipt, {"source":source, "sha256": h, "bytes": src.stat().st_size})
            annual, info = inspect(db, src, year)
            if edition==POPSVS_EDITION:
                need(info["total"]==POPSVS_TOTALS[year],f"POPSVS national total mismatch: {year}")
            dest = aggregates / f"{year}.parquet"
            copy(db, annual, dest)
            info.update(source=source, sha256=sha(src), bytes=src.stat().st_size)
            entries.append(info)
            atomic_json(status_file,dict(status="POP_RUNNING",**lineage,completed=len(entries),active=year))
            print(f"POP_OK {year} {info['municipalities']} municipios {info['total']} habitantes", flush=True)
        files = ",".join(q(aggregates / f"{y}.parquet") for y in range(start, end+1))
        base = f"SELECT * FROM read_parquet([{files}])"
        if proxy:
            need(end == 2025, "2026 proxy requires 2025")
            base += f" UNION ALL SELECT co_ibge,2026,qt_populacao,2025,true FROM read_parquet({q(aggregates/'2025.parquet')})"
        copy(db, base, out / "populacao_municipal.parquet")
        # Retain full age-sex distribution at source grain and record schema/domains.
        with (out / "comparacao_bh.tsv").open("w") as f:
            w=csv.writer(f, delimiter="\t", lineterminator="\n")
            w.writerow(["ano","pop_edicao","pop_psql_informada","diferenca"])
            for e in entries:
                ref=BH.get(e["year"])
                w.writerow([e["year"], e["bh"], ref, e["bh"]-ref if ref is not None else ""])
        with (out/"populacao_nacional.tsv").open("w") as f:
            w=csv.writer(f,delimiter="\t",lineterminator="\n")
            w.writerow(["ano","municipios","habitantes","zero_populacao","total_informado","diferenca"])
            for e in entries:
                expected=POPSVS_TOTALS.get(e["year"]) if edition==POPSVS_EDITION else None
                w.writerow([e["year"],e["municipalities"],e["total"],e["zero_population"],expected,
                            e["total"]-expected if expected is not None else ""])
        atomic_json(status_file, dict(status="POP_COMPLETE", **lineage, entries=entries,
            completed=len(entries),production_assignments=0,test_consumed=False,
            total_sha256=sha(out/"populacao_municipal.parquet"),
            national_totals_verified=edition==POPSVS_EDITION,
            warning="Municipal totals follow the input sum contract; review age-sex domains before stratification. Local 2026 is from its own partition, not a 2025 proxy."))
        print("POP_COMPLETE", out, flush=True)

def selftest():
    with TemporaryDirectory() as d:
        p=Path(d)
        src=p/"fixture";src.mkdir()
        with duckdb.connect() as db:
            db.execute(f"""COPY (SELECT * FROM (VALUES
                ('3106200',2025,'F',40,40),('3106200',2025,'M',40,60),
                ('5208707',2025,'F',40,20)) x(co_municipio,ano,sexo,idade,populacao))
                TO {q(src/'2025.parquet')} (FORMAT PARQUET)""")
        build(p/"out",2025,2025,src,True)
        with duckdb.connect() as db:
            a=db.execute(f"SELECT co_ibge,ano,qt_populacao,ano_fonte,populacao_proxy FROM read_parquet({q(p/'out/populacao_municipal.parquet')}) ORDER BY 1,2").fetchall()
            assert a==[('310620',2025,100,2025,False),('310620',2026,100,2025,True),
                       ('520870',2025,20,2025,False),('520870',2026,20,2025,True)]
        build(p/"out",2025,2025,src,True) # checkpoint reuse
        # Local edition includes a separate 2026 partition; no proxy is allowed.
        for year,qty in [(2025,100),(2026,105)]:
            dest=src/f"ano={year}";dest.mkdir()
            with duckdb.connect() as db:
                db.execute(f"COPY (SELECT '3106200' co_municipio,{year} ano,'F' sexo,40 idade,{qty} populacao) TO {q(dest/'part-000.parquet')} (FORMAT PARQUET)")
        (src/'2025.parquet').unlink()
        build(p/"local",2025,2026,src,False,"FIXTURE-2026")
        with duckdb.connect() as db:
            a=db.execute(f"SELECT ano,qt_populacao,ano_fonte,populacao_proxy FROM read_parquet({q(p/'local/populacao_municipal.parquet')}) ORDER BY ano").fetchall()
        assert a==[(2025,100,2025,False),(2026,105,2026,False)]
        build(p/"local",2025,2026,src,False,"FIXTURE-2026")
        try:
            build(p/"local",2025,2026,src,False,"OTHER")
        except RuntimeError as e:
            assert "different edition" in str(e)
        else:
            raise AssertionError("changed edition accepted")
    print("SELFTEST_OK V5L population")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path)
    p.add_argument("--start",type=int,default=FIRST)
    p.add_argument("--end",type=int,default=LAST)
    p.add_argument("--proxy-2026",action="store_true")
    p.add_argument("--local-root",type=Path,help="Directory with ano=YYYY/part-000.parquet")
    p.add_argument("--edition",help="Local data edition identifier")
    p.add_argument("--self-test",action="store_true")
    a=p.parse_args()
    if a.self_test:
        selftest()
        return
    max_year=LOCAL_LAST if a.local_root is not None else LAST
    if not a.output or not 2000 <= a.start <= a.end <= max_year:
        p.error(f"output and years 2000–{max_year} required")
    if a.local_root is not None and (not a.local_root.is_dir() or not a.edition):
        p.error("local input requires an existing directory and --edition")
    if a.edition==POPSVS_EDITION and a.local_root is None:
        p.error("POPSVS candidate requires local source")
    if a.proxy_2026 and a.end != 2025:
        p.error("proxy requires 2025")
    os.umask(0o077)
    build(a.output,a.start,a.end,local=a.local_root,proxy=a.proxy_2026,edition=a.edition)

if __name__=="__main__":
    main()
