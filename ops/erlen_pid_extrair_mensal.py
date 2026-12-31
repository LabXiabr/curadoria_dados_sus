#!/usr/bin/env python3
"""Export only aggregate checkpoint counts. Run on bureta, no microdata reads."""
import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path

COUNT = (
    "registros", "originais", "recuperaveis_c", "episodios_s", "isolados_u",
    "nao_resolvidos", "candidatos_m", "candidatos_g", "cand_vetados",
    "cnspcn_ausentes", "outros_formatos", "chaves_avaliadas", "conflitos",
    "sexo_informado", "idade_informada",
)
KEY = ("uf", "comp", "sub", "pcdt", "procgrp")

def load(root, version):
    records = {}
    monthly_counts = 0
    for p in sorted((root / "private/month").glob("*/*/done.json")):
        with p.open() as f:
            d = json.load(f)
        uf, comp = p.parent.parent.name, p.parent.name
        if d["fp"]["uf"] != uf or d["fp"]["comp"] != comp:
            raise ValueError(f"Checkpoint incompatível: {p}")
        for r in d["counts"]:
            if r["uf"] != uf or r["comp"] != comp:
                raise ValueError(f"Contagem incompatível: {p}")
            k = (uf, comp, r["sub"], r["pcdt"], r["procgrp"])
            if k not in records:
                records[k] = [0] * len(COUNT)
            for i, x in enumerate(COUNT):
                n = r[x]
                if not isinstance(n, int) or n < 0:
                    raise ValueError(f"Contagem inválida: {p}, {x}")
                records[k][i] += n
        monthly_counts += 1
    print(f"{version}: {monthly_counts} checkpoints concluídos, {len(records)} estratos", file=sys.stderr)
    return records

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--g", type=Path, default=Path("/var/tmp/erlen_v5g_bureta_ferre"))
    p.add_argument("--h", type=Path, default=Path("/var/tmp/erlen_v5h_bureta_ferre"))
    p.add_argument("--from-comp", default="200801")
    p.add_argument("--to-comp", default="202612")
    a = p.parse_args()
    g, h = load(a.g, "V5G"), load(a.h, "V5H")
    if not g:
        raise SystemExit("Nenhum checkpoint V5G. Execute na bureta ou informe --g.")
    if not h:
        print("V5H sem checkpoints: AQ/AR serão contagens de contexto da V5G, não ledgers persistidos.", file=sys.stderr)
    # H takes precedence at the complete subsystem/month scope, never by a
    # partially matched PCDT. G contains administrative AQ/AR context counts.
    hscopes = {(k[0], k[1], k[2], k[4]) for k in h}
    out = {}
    for k, values in g.items():
        if (k[0], k[1], k[2], k[4]) in hscopes:
            continue
        source = "V5G_CONTEXTO" if k[2] in ("AQ", "AR") else "V5G"
        out[k] = (values, source)
    for k, values in h.items():
        out[k] = (values, "V5H")
    w = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    w.writerow((*KEY, *COUNT, "versao_fonte"))
    total = 0
    for k, (vals, src) in sorted(out.items()):
        if not a.from_comp <= k[1] <= a.to_comp:
            continue
        n, r, c, s, u, pending, m, g_count, *_ = vals
        if n != r + c + s + u or pending != s+u or m+g_count > pending:
            raise ValueError(f"Classes não conciliam: {k}")
        vals = list(vals)
        if k[2] == "PA":
            # PA missing_raw / invalid_raw are deliberately false in G/H.
            # Missingness is undefined, not zero.
            vals[COUNT.index("cnspcn_ausentes")] = ""
            vals[COUNT.index("outros_formatos")] = ""
        w.writerow((*k, *vals, src))
        total += n
    print(f"Registros contabilizados no recorte: {total:,}", file=sys.stderr)

if __name__ == "__main__":
    main()
