#!/usr/bin/env bash
# V5L.1 DEV only; public population may be copied, medical caches stay local.
set -Eeuo pipefail
umask 077
ARQ=suslabx_pid_v5l1_shamam_territorio.py
REF=bd74d622873c62ad9366d621ed813eeaa596cf7f
SHA=7a4b9663358cf017208d811be1149587c18886018a5f41316d413b9361ecb62c
SELF=bequer_pid_v5l1_20270102.sh
POP=/var/tmp/erlen_v5l_popsvs_20270102
DIR="$HOME/pid_v5b_distribuido_exec"
LOCAL="$HOME/Downloads/erlen_pid_v5l1_20270102"
MODE=${1:-status}
if [[ "$MODE" == worker ]]; then
    shift
    H=$(hostname -s)
    test "$H" = "$1"
    shift
    OUT="/var/tmp/erlen_v5l1_${H}_ferre"
    PACK="$HOME/pid_v5l1_${H}_resultados_20270102.tar.gz"
    END="$HOME/pid_v5l1_${H}_FIM_20270102.txt"
    cd "$DIR"
    if [[ "$H" == bureta ]]; then
        PY="$HOME/.venvs/suslabx-identidade/bin/python"; UF=SP
        MIN=470; THREADS=8; MEM=8GB; RSS=24; NEG=300000; NICE=5
    elif [[ "$H" == pipeta ]]; then
        PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; UF=GO
        MIN=350; THREADS=4; MEM=5GB; RSS=19; NEG=300000; NICE=10
    else
        exit 2
    fi
    exec 9>.v5d_worker.lock
    flock -n 9 || { echo 'Outro processo V5D/V5L utiliza este cache.'; exit 2; }
    rm -f "$END"
    finish() {
        local rc=$? prc=1
        trap - EXIT
        set +e
        if test -s "$OUT/status.json"; then
            "$PY" -u "$ARQ" pack --output "$OUT" --archive "$PACK"
            prc=$?
        fi
        {
            echo "=== V5L.1 $H ENCERRADA: executor=$rc exportacao=$prc ==="
            date -Iseconds
            test ! -s "$OUT/status.json" || cat "$OUT/status.json"
            test "$prc" != 0 || ls -lh "$PACK"
        } | tee "$END.tmp"
        mv "$END.tmp" "$END"
        exit "$rc"
    }
    trap finish EXIT
    date -Iseconds
    test -x "$PY"
    echo "$SHA  $ARQ" | sha256sum -c -
    "$PY" -m py_compile "$ARQ"
    "$PY" -u "$ARQ" self-test
    "$PY" - <<'PY'
import os,json
from pathlib import Path
p=Path('/var/tmp/erlen_v5l_popsvs_20270102/status.json')
x=json.loads(p.read_text())
assert x['status']=='POP_COMPLETE' and x['edition']=='POPSVS-candidata-20270102'
print('POP_SCHEMA_2026',x['entries'][-1]['schema'])
print('POP_DOMAINS_2026',x['entries'][-1]['domains'])
PY
    # Conservative, checkpoint-aware caps. If hot or busy, use fewer threads.
    R=$("$PY" -u suslabx_pid_v5d1_retomada.py resources)
    echo "V5L_RESOURCES $R"
    THREADS=$("$PY" -c 'import json,sys; x=json.loads(sys.argv[1]); assert x["ready"],"host resource preflight refused"; print(min(int(sys.argv[2]),x["ml_threads"]))' "$R" "$THREADS")
    mkdir -p "$OUT"
    chmod 700 "$OUT"
    if [[ -s "$OUT/status.json" ]] && "$PY" -c 'import json,sys;sys.exit(json.load(open(sys.argv[1]))["status"]!="V5L_COMPLETE")' "$OUT/status.json"; then
        echo 'V5L ja completa, reexportando.'
        exit 0
    fi
    nice -n "$NICE" timeout --signal=INT --kill-after=120s "${MIN}m" "$PY" -u "$ARQ" worker \
        --uf "$UF" --output "$OUT" --pop "$POP" --budget-min "$((MIN-5))" \
        --memory "$MEM" --ml-threads "$THREADS" --sql-threads 2 \
        --max-rss-gib "$RSS" --min-free-gib 5 --max-neg "$NEG" "$@"
    exit 0
fi

test "$(hostname -s)" = bequer
mkdir -p "$LOCAL" "$HOME/.ssh"
SSH=(ssh -o ConnectTimeout=15 -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -o ControlMaster=auto -o ControlPersist=600 -o "ControlPath=$HOME/.ssh/erlen-v5l1-%C")
SCP=(scp -o ConnectTimeout=15 -o ControlMaster=auto -o ControlPersist=600 -o "ControlPath=$HOME/.ssh/erlen-v5l1-%C")
status_host() {
    local H=$1
    "${SSH[@]}" "$H" 'bash -s' <<'REMOTE'
H=$(hostname -s)
O="/var/tmp/erlen_v5l1_${H}_ferre"
L="$HOME/pid_v5l1_${H}_20270102.log"
E="$HOME/pid_v5l1_${H}_FIM_20270102.txt"
date -Iseconds
test ! -s "$O/status.json" || cat "$O/status.json"
free -h
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -8 "$L" 2>/dev/null || true
if pgrep -f '[p]ython.*suslabx_pid_v5l1_shamam_territorio.py worker|[b]ash .*bequer_pid_v5l1_20270102.sh worker' >/dev/null; then
    echo '__ACTIVE__'
elif test -s "$E"; then
    head -2 "$E"
    echo '__FINISHED__'
else
    echo '__NO_EXECUTOR__'
fi
REMOTE
}
collect_host() {
    local H=$1 base="pid_v5l1_${1}" f
    if ! "${SSH[@]}" "$H" "test -s \"\$HOME/${base}_FIM_20270102.txt\""; then
        echo "$H: ainda sem marcador de encerramento"; return 0
    fi
    for f in "${base}_FIM_20270102.txt" "${base}_20270102.log" "${base}_resultados_20270102.tar.gz"; do
        if "${SSH[@]}" "$H" "test -s \"\$HOME/$f\""; then
            "${SCP[@]}" "$H:$f" "$LOCAL/$f.tmp" && mv "$LOCAL/$f.tmp" "$LOCAL/$f"
        fi
    done
    ls -lh "$LOCAL/${base}"* 2>/dev/null || true
}
monitor() {
    local H snapshot count
    while :; do
        count=0
        for H in bureta pipeta; do
            echo "========== $H =========="
            if snapshot=$(status_host "$H"); then
                printf '%s\n' "$snapshot"
                if grep -qx '__FINISHED__' <<<"$snapshot"; then
                    collect_host "$H" || true
                    count=$((count+1))
                elif grep -qx '__NO_EXECUTOR__' <<<"$snapshot"; then
                    echo "$H: sem executor e sem marcador; conferir log antes de retomar."
                    count=$((count+1))
                fi
            else
                echo "$H: consulta indisponivel, sera repetida."
            fi
        done
        if [[ $count -eq 2 ]]; then
            echo "=== CONSULTA ENCERRADA: $LOCAL ==="
            return
        fi
        sleep 60
    done
}
case "$MODE" in
start)
    # Download code once on bequer, fixed SHA; do not rely on remote DNS.
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$LOCAL/$ARQ.tmp"
    echo "$SHA  $LOCAL/$ARQ.tmp" | sha256sum -c -
    mv "$LOCAL/$ARQ.tmp" "$LOCAL/$ARQ"
    for H in bureta pipeta; do
        "${SSH[@]}" "$H" 'test -d "$HOME/pid_v5b_distribuido_exec" && hostname -s && df -h /var/tmp'
    done
    # Public POPSVS snapshot already present in pipeta. Copy ONLY exact
    # public inputs via bequer if missing. Never move clinical data.
    P_SHA=$("${SSH[@]}" pipeta "sha256sum '$POP/status.json'" | awk '{print $1}')
    [[ "$P_SHA" =~ ^[a-f0-9]{64}$ ]]
    B_SHA=$("${SSH[@]}" bureta "if test -s '$POP/status.json'; then sha256sum '$POP/status.json'; fi" | awk '{print $1}')
    if [[ "$P_SHA" != "$B_SHA" ]]; then
        [[ -z "$B_SHA" ]] || { echo 'Snapshot populacional divergente em bureta; nao sobrescrito.'; exit 1; }
        "${SSH[@]}" pipeta "tar -C '$POP' -cf - status.json source_lineage.json populacao_municipal.parquet raw" > "$LOCAL/pop_publico.tar.tmp"
        "${SSH[@]}" bureta "set -e; umask 077; test ! -e '$POP'; T='$POP.incoming'; test ! -e \"\$T\"; mkdir -p \"\$T\"; tar -xf - -C \"\$T\"; echo '$P_SHA  '$POP'.incoming/status.json' | sha256sum -c -; mv \"\$T\" '$POP'" < "$LOCAL/pop_publico.tar.tmp"
        rm -f "$LOCAL/pop_publico.tar.tmp"
    else
        echo 'Snapshot POPSVS ja sincronizado.'
    fi
    # Override semantic domain mappings only when explicitly supplied.
    opts=()
    for key in SEX_COL AGE_COL MALE FEMALE; do
        var="V5L_$key"
        if [[ -n ${!var:-} ]]; then k=${key,,};opts+=("--${k//_/-}" "${!var}"); fi
    done
    for H in bureta pipeta; do
        if ! "${SSH[@]}" "$H" 'flock -n "$HOME/pid_v5b_distribuido_exec/.v5d_worker.lock" true'; then
            echo "$H: cache ocupado, nao iniciando outra tarefa"
            continue
        fi
        "${SCP[@]}" "$LOCAL/$ARQ" "$H:pid_v5b_distribuido_exec/$ARQ"
        "${SCP[@]}" "$0" "$H:pid_v5b_distribuido_exec/$SELF"
        printf -v args '%q ' "$H" "${opts[@]}"
        "${SSH[@]}" "$H" "cd \"\$HOME/pid_v5b_distribuido_exec\"; rm -f \"\$HOME/pid_v5l1_${H}_FIM_20270102.txt\"; nohup bash ./$(printf %q "$SELF") worker $args </dev/null > \"\$HOME/pid_v5l1_${H}_20270102.log\" 2>&1 & echo '$H PID:' \$!"
    done
    echo "Ctrl+C fecha somente o monitor; execucao continua nas duas maquinas."
    monitor
    ;;
status|collect)
    for H in bureta pipeta; do
        echo "========== $H =========="
        status_host "$H" || true
        if [[ "$MODE" == collect ]]; then collect_host "$H" || true; fi
    done
    ;;
monitor) monitor ;;
*) echo "Uso: $SELF start|status|monitor|collect" >&2;exit 2 ;;
esac
