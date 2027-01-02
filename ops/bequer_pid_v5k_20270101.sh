#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
SELF=$(readlink -f "$0")
DIR=$(dirname "$SELF")
CODE="$DIR/suslabx_pid_v5k_homologacao.py"
PIN=ec66af4308a34119693a36e616165edaff898dbe6da79dd228a48f56998d17e9
EX=pid_v5k_exec_20270101
ARQ=$(basename "$SELF")
OUT=/dados/abertos/suslabx/staging/erlen_pid/20270101_v5k
PIP=/var/tmp/erlen_v5k_pipeta_ferre
H=$(hostname -s)
LOG="$HOME/pid_v5k_${H}_20270101.log"
PACK="$HOME/pid_v5k_${H}_20270101_resultados.tar.gz"
FIM="$HOME/pid_v5k_${H}_20270101_FIM.txt"
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=3)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=3)
check(){ echo "$PIN  $CODE" | sha256sum -c -; }
remote_install(){
    for HOST in bureta pipeta; do
        "${SSH[@]}" "$HOST" "umask 077; mkdir -p -m700 \$HOME/$EX"
        "${SCP[@]}" "$CODE" "$HOST:$EX/suslabx_pid_v5k_homologacao.py.incoming"
        "${SCP[@]}" "$SELF" "$HOST:$EX/$ARQ.incoming"
        "${SSH[@]}" "$HOST" "set -e; cd \$HOME/$EX; echo '$PIN  suslabx_pid_v5k_homologacao.py.incoming' | sha256sum -c -; for F in suslabx_pid_v5k_homologacao.py $ARQ; do if test -e \$F; then cmp -s \$F \$F.incoming; rm \$F.incoming; else mv \$F.incoming \$F; fi; done"
    done
}
status_all(){
    for HOST in bureta pipeta; do
        echo "========== $HOST =========="
        "${SSH[@]}" "$HOST" 'bash -s' <<'EOF'
H=$(hostname -s)
date -Iseconds
if test "$H" = bureta; then
    D=/dados/abertos/suslabx/staging/erlen_pid/20270101_v5k
else
    D=/var/tmp/erlen_v5k_pipeta_ferre
fi
for F in "$D"/*status.json; do
    if test -s "$F"; then echo "--- $(basename "$F")"; cat "$F"; fi
done
echo "=== EXECUTORES ==="
pgrep -af '[s]uslabx_pid_v5k_homologacao.py (audit|catalog|finalize)|[b]equer_pid_v5k_20270101.sh (run|pipeta)' || true
echo "=== LOG ==="
tail -12 "$HOME/pid_v5k_${H}_20270101.log" 2>/dev/null || true
echo "=== RESULTADOS ==="
ls -lh "$HOME/pid_v5k_${H}_20270101_resultados.tar.gz" 2>/dev/null || true
free -h
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
EOF
    done
}
collect(){
    local D="$HOME/Downloads/erlen_pid_v5k/$(date +%Y%m%d_%H%M%S)"
    mkdir -p "$D"/{bureta,pipeta}
    status_all | tee "$D/monitor.txt"
    for HOST in bureta pipeta; do
        for F in "pid_v5k_${HOST}_20270101_resultados.tar.gz" "pid_v5k_${HOST}_20270101_FIM.txt"; do
            if "${SSH[@]}" "$HOST" "test -s \$HOME/$F"; then
                "${SCP[@]}" "$HOST:$F" "$D/$HOST/$F.tmp"
                if [[ "$F" == *.tar.gz ]]; then tar -tzf "$D/$HOST/$F.tmp" >/dev/null; fi
                mv "$D/$HOST/$F.tmp" "$D/$HOST/$F"
            fi
        done
    done
    printf '%s\n' "$D" > "$HOME/Downloads/erlen_pid_v5k/latest_collection.txt"
    echo "=== COLETA: $D ==="; du -ah "$D" | sort -h
}
finish(){
    local rc=$?
    trap - EXIT; set +e
    "$PY" "$CODE" pack --output "$DEST" --archive "$PACK"
    local exp=$?
    { echo "=== V5K $H ENCERRADA executor=$rc exportacao=$exp ==="; date -Iseconds
      for F in "$DEST"/*status.json; do test ! -s "$F" || cat "$F"; done
      ls -lh "$PACK"; } | tee "$FIM.tmp"
    mv "$FIM.tmp" "$FIM"
    printf '\a'
    exit "$rc"
}
case "${1:-}" in
start)
    test "$H" = bequer
    check
    DEADLINE=${2:-$(date -d '2027-01-02 10:00:00 -0300' +%s)}
    [[ "$DEADLINE" =~ ^[0-9]+$ ]] && ((DEADLINE>$(date +%s)+900))
    remote_install
    "${SSH[@]}" bureta "bash \$HOME/$EX/$ARQ launch $DEADLINE"
    echo 'Ctrl+C encerra apenas a visualização; Bureta dirige a fila.'
    mkdir -p "$HOME/Downloads/erlen_pid_v5k"
    nohup bash "$SELF" monitor </dev/null >>"$HOME/Downloads/erlen_pid_v5k/monitor.log" 2>&1 &
    MON=$!
    echo "Monitor local PID=$MON"
    tail --pid="$MON" -n 20 -F "$HOME/Downloads/erlen_pid_v5k/monitor.log"
    ;;
launch)
    test "$H" = bureta
    check
    DEADLINE=${2:?}; [[ "$DEADLINE" =~ ^[0-9]+$ ]] && ((DEADLINE>$(date +%s)+900))
    mkdir -p -m700 "$OUT"
    exec 9>"$OUT/.launch.lock"; flock -n 9
    if test -s "$OUT/worker.pid"; then
        P=$(cat "$OUT/worker.pid")
        if [[ "$P" =~ ^[1-9][0-9]*$ ]] && ps -p "$P" -o args= | grep -Fq "$SELF run"; then
            echo "V5K já ativa: $P"; exit 0
        fi
    fi
    if test -s "$OUT/candidate/READY_FOR_REVIEW.json" && grep -Fq 'V5K_READY_FOR_REVIEW' "$OUT/finalize_status.json"; then
        echo "V5K candidata já concluída. Utilize collect."; exit 0
    fi
    PY="$HOME/.venvs/suslabx-identidade/bin/python"; test -x "$PY"
    "$PY" -u "$CODE" self-test
    "${SSH[@]}" pipeta "test -s \$HOME/$EX/$ARQ; test -s \$HOME/pid_v5i1_pipeta_20261231_172708_iq_resultados.tar.gz"
    test -s /dados/abertos/suslabx/staging/erlen_pid/20270101_v5j/STAGING_REVIEW.json
    nohup bash "$SELF" run "$DEADLINE" </dev/null >>"$LOG" 2>&1 9>&- &
    echo "$!" >"$OUT/worker.pid"
    echo "V5K Bureta PID=$!; prazo=$(date -d "@$DEADLINE" -Iseconds)"
    ;;
run)
    test "$H" = bureta
    DEADLINE=${2:?}; [[ "$DEADLINE" =~ ^[0-9]+$ ]]
    mkdir -p -m700 "$OUT"
    exec 8>"$OUT/.run.lock"; flock -n 8
    check
    PY="$HOME/.venvs/suslabx-identidade/bin/python"
    DEST=$OUT
    trap finish EXIT
    echo "=== V5K START $(date -Iseconds) ==="
    "${SSH[@]}" pipeta "bash \$HOME/$EX/$ARQ pipeta $DEADLINE" >"$OUT/pipeta.log" 2>&1 &
    PID_K=$!
    echo "PIPETA_TASK=$PID_K"
    A=0; C=0
    nice -n 10 "$PY" -u "$CODE" audit --output "$OUT" --deadline "$DEADLINE" \
        --workers 2 --threads 3 --memory 8GB --spill /var/tmp/erlen_v5k_spill_ferre || A=$?
    wait "$PID_K" || C=$?
    echo "WORKERS_RC audit=$A catalog=$C"
    if ((C==0)); then
        for F in catalog_status.json catalogo_preliminar.tsv; do
            "${SCP[@]}" "pipeta:$PIP/$F" "$OUT/$F.incoming"
            mv "$OUT/$F.incoming" "$OUT/$F"
        done
    fi
    if ((A || C)); then exit 75; fi
    nice -n 10 "$PY" -u "$CODE" finalize --output "$OUT" --deadline "$DEADLINE"
    # preview private; do not touch Apache or the existing protected URL.
    "${SCP[@]}" "$OUT/candidate/index.html" "pipeta:$PIP/index_v5k_candidate.html.incoming"
    "${SSH[@]}" pipeta "cd '$PIP'; echo '$(sha256sum "$OUT/candidate/index.html" | awk '{print $1}')  index_v5k_candidate.html.incoming' | sha256sum -c -; mv index_v5k_candidate.html.incoming index_v5k_candidate.html"
    echo 'V5K candidata com preview privado verificado. Produção NÃO ativada.'
    ;;
pipeta)
    test "$H" = pipeta
    DEADLINE=${2:?}; [[ "$DEADLINE" =~ ^[0-9]+$ ]]
    mkdir -p -m700 "$PIP"
    exec 7>"$PIP/.run.lock"; flock -n 7
    check
    PY=$(command -v python3)
    DEST=$PIP
    trap finish EXIT
    echo "=== V5K PIPETA $(date -Iseconds) ===" | tee -a "$LOG"
    nice -n 15 ionice -c3 "$PY" -u "$CODE" catalog --output "$PIP" --deadline "$DEADLINE" 2>&1 | tee -a "$LOG"
    ;;
monitor)
    test "$H" = bequer
    mkdir -p "$HOME/Downloads/erlen_pid_v5k"
    exec 6>"$HOME/Downloads/erlen_pid_v5k/.monitor.lock"; flock -n 6 || exit 0
    while :; do
        date -Iseconds
        status_all || true
        if "${SSH[@]}" bureta 'bash -s' <<'EOF'
D=/dados/abertos/suslabx/staging/erlen_pid/20270101_v5k
test -s "$D/worker.pid" || exit 1
P=$(cat "$D/worker.pid")
if [[ "$P" =~ ^[1-9][0-9]*$ ]] && ps -p "$P" -o args= | grep -Fq 'bequer_pid_v5k_20270101.sh run'; then exit 1; fi
test -s "$HOME/pid_v5k_bureta_20270101_FIM.txt"
EOF
        then
            collect
            echo '=== V5K ENCERRADA; COLETA AUTOMÁTICA CONCLUÍDA ==='
            printf '\a'
            break
        fi
        sleep 1800
    done
    ;;
status) status_all ;;
collect) collect ;;
*) echo "Uso: $0 start [deadline_epoch] | status | collect"; exit 2 ;;
esac

