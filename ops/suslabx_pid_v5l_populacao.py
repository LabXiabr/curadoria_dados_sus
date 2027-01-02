#!/usr/bin/env python3
"""V5L: public SUSLabX demographic reference, immutable input snapshots.

No patient data, production writes, database access or model training.
Municipal totals use the sum contract of the supplied public dataset.
2026 is a flagged 2025 proxy, never a source observation.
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
# Comparison baseline supplied by the project owner (PSQL, municipality 310620).
BH = dict(zip(range(2008, 2026), [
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
    checks = db.execute(f"""SELECT count(*),sum(qt_populacao),min(qt_populacao)
                            FROM ({annual})""").fetchone()
    need(checks[0] == distinct6 and checks[2] > 0, f"invalid annual total: {year}")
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
        bh=bh[0], schema=[list(s[:2]) for s in schema], domains=domains)

def build(out, start, end, local=None, proxy=False):
    out.mkdir(parents=True, exist_ok=True)
    raw = out / "raw"
    raw.mkdir(exist_ok=True)
    aggregates = out / "annual"
    aggregates.mkdir(exist_ok=True)
    entries = []
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='3GB'")
        for year in range(start, end + 1):
            src = raw / f"{year}.parquet"
            receipt = raw / f"{year}.json"
            url = f"{BASE}ano={year}/part-000.parquet"
            if receipt.exists():
                r = json.loads(receipt.read_text())
                need(src.is_file() and sha(src) == r["sha256"] and r["url"] == url,
                     f"raw snapshot changed: {year}")
            else:
                tmp = src.with_suffix(".incoming")
                if local is None:
                    subprocess.run(["curl", "-fsSL", "--retry", "3", "--max-time", "180",
                                    "-o", str(tmp), url], check=True)
                else:
                    import shutil
                    shutil.copyfile(local / f"{year}.parquet", tmp)
                inspect(db, tmp, year)
                h = sha(tmp)
                os.replace(tmp, src)
                atomic_json(receipt, {"url": url, "sha256": h, "bytes": src.stat().st_size})
            annual, info = inspect(db, src, year)
            dest = aggregates / f"{year}.parquet"
            copy(db, annual, dest)
            info.update(url=url, sha256=sha(src), bytes=src.stat().st_size)
            entries.append(info)
            print(f"POP_OK {year} {info['municipalities']} municipios {info['total']} habitantes", flush=True)
        files = ",".join(q(aggregates / f"{y}.parquet") for y in range(start, end+1))
        base = f"SELECT * FROM read_parquet([{files}])"
        if proxy:
            need(end == 2025, "2026 proxy requires 2025")
            base += f" UNION ALL SELECT co_ibge,2026,qt_populacao,2025,true FROM read_parquet({q(aggregates/'2025.parquet')})"
        copy(db, base, out / "populacao_municipal.parquet")
        # Retain full age-sex distribution at source grain and record schema/domains.
        atomic_json(out / "status.json", dict(status="POP_COMPLETE", source=BASE,
            first=start,last=end,proxy_2026=proxy, entries=entries,
            production_assignments=0,test_consumed=False,
            total_sha256=sha(out/"populacao_municipal.parquet"),
            warning="Municipal total follows public sum contract; review dimension domains before using age-sex strata. Proxy is not observed."))
        with (out / "comparacao_bh.tsv").open("w") as f:
            w=csv.writer(f, delimiter="\t", lineterminator="\n")
            w.writerow(["ano","pop_publica","pop_psql_informada","diferenca"])
            for e in entries:
                ref=BH.get(e["year"])
                w.writerow([e["year"], e["bh"], ref, e["bh"]-ref if ref is not None else ""])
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
    print("SELFTEST_OK V5L population")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path)
    p.add_argument("--start",type=int,default=FIRST)
    p.add_argument("--end",type=int,default=LAST)
    p.add_argument("--proxy-2026",action="store_true")
    p.add_argument("--self-test",action="store_true")
    a=p.parse_args()
    if a.self_test:
        selftest()
        return
    if not a.output or not 2000 <= a.start <= a.end <= LAST:
        p.error("output and years 2000–2025 required")
    if a.proxy_2026 and a.end != 2025:
        p.error("proxy requires 2025")
    os.umask(0o077)
    build(a.output,a.start,a.end,proxy=a.proxy_2026)

if __name__=="__main__":
    main()
