#!/usr/bin/env bash
# V5H national append-only persistence, conditional audit, annual/historical IQ windows.
set -Eeuo pipefail
umask 077
H=$(hostname -s)
PYFILE=suslabx_pid_v5h_nacional.py
GDEP=suslabx_pid_v5g_persistencia.py
GDEP_SHA=ebd777f35ce113cc277cf1dfa62861313ce4023ad659e9b0165845fc59a099c7
DEP=suslabx_pid_v5f_nacional.py
DEP_SHA=0b050219323b3e48514df752b56946aa4dad2b868615bba0ccba11865e08db83
MAP=pcdt_cid_20260704.json
MAP_SHA=8d4ada44c2522b89a92cdd8eb01de392f285881a6867ebe34e21f3bb7277c57c
SELF=$(readlink -f "$0")
SRC=$(dirname "$SELF")
HOMEEXEC="$HOME/pid_v5b_distribuido_exec"
ROOT="$HOME/Downloads/erlen_pid_v5h"
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=2)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=2)

case "${1:-}" in
worker)
    RUN=${2:?}; PIN=${3:?}; [[ "$RUN" =~ ^[0-9]{8}_[0-9]{6}$ && "$PIN" =~ ^[0-9a-f]{64}$ ]]
    case "$H" in
        bureta) PY="$HOME/.venvs/suslabx-identidade/bin/python"; MODE=source; MEM=14GB; TH=3; RSS=24; MIN=720; MAX=730; RUNNER=() ;;
        pipeta) PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; MODE=iq; MEM=8GB; TH=2; RSS=18; MIN=1080; MAX=1090
            CPUSET=$(python3 -c 'import os; print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')
            RUNNER=(nice -n 10 taskset -c "$CPUSET") ;;
        *) exit 2 ;;
    esac
    OUT="/var/tmp/erlen_v5h_${H}_ferre"
    PACK="$HOME/pid_v5h_${H}_${RUN}_resultados.tar.gz"
    FIM="$HOME/pid_v5h_${H}_${RUN}_FIM.txt"
    mkdir -p "$OUT"; chmod 700 "$OUT"
    finish() {
        local rc=$? erc=0
        trap - EXIT
        set +e
        if test -x "$PY" && test -s "$SRC/$PYFILE"; then
            "$PY" "$SRC/$PYFILE" pack --output "$OUT" --archive "$PACK" || erc=$?
        else erc=2; fi
        {
            echo "=== V5H $H ENCERRADA: executor=$rc exportacao=$erc ==="
            date -Iseconds; cat "$OUT/status.json" 2>/dev/null || true; cat "$OUT/audit_status.json" 2>/dev/null || true; ls -lh "$PACK" 2>/dev/null || true
        } | tee "$FIM.tmp"
        mv "$FIM.tmp" "$FIM"
        exit "$rc"
    }
    trap finish EXIT
    test -x "$PY"; test -d "$HOMEEXEC"
    printf '%s  %s\n%s  %s\n%s  %s\n%s  %s\n' "$PIN" "$SRC/$PYFILE" "$MAP_SHA" "$SRC/$MAP" "$DEP_SHA" "$SRC/$DEP" "$GDEP_SHA" "$SRC/$GDEP" | sha256sum -c -
    # Shared lock held by V5E and earlier V5D workers. Wait without load.
    cd "$HOMEEXEC"
    exec 9>.v5d_worker.lock
    echo "WAIT_PREVIOUS $(date -Iseconds) $H -- shared worker lock"
    if ! flock -w 43200 9; then echo 'WAIT_EXPIRED: another worker still active'; exit 75; fi
    echo "LOCK_ACQUIRED $(date -Iseconds) $H"
    if pgrep -af '[p]ython.*suslabx_pid_v5(e_identificabilidade|f_nacional|g_persistencia|h_nacional).py (audit|dev|source|iq)' ; then
        echo 'PREVIOUS_PROCESS_ACTIVE: refusing overlap'; exit 75
    fi
    echo "=== V5H $H $MODE ==="; free -h; df -h /var/tmp
    "$PY" -m py_compile "$SRC/$PYFILE"
    # Separate fixture dir, never real output.
    T=$(mktemp -d "$SRC/selftest.XXXXXX")
    "${RUNNER[@]}" timeout 10m "$PY" -u "$SRC/$PYFILE" self-test --output "$T" --memory 1GB --threads 1
    "${RUNNER[@]}" timeout --signal=INT --kill-after=120s "${MAX}m" \
        "$PY" -u "$SRC/$PYFILE" "$MODE" --output "$OUT" --mapping "$SRC/$MAP" --run-id "$RUN" \
        --budget-min "$MIN" --memory "$MEM" --threads "$TH" --max-rss-gib "$RSS"
    if [[ "$MODE" == source ]]; then
        echo "=== FILA 2: AUDITORIA DE LEDGERS (somente depois de SOURCE_COMPLETE) ==="
        timeout --signal=INT --kill-after=120s 250m "$PY" -u "$SRC/$PYFILE" audit \
            --output "$OUT" --run-id "$RUN" --budget-min 240 --memory "$MEM" --threads "$TH" --max-rss-gib "$RSS"
    fi
    ;;
start)
    test "$H" = bequer
    PIN=${2:?SHA256 Python}; [[ "$PIN" =~ ^[0-9a-f]{64}$ ]]
    printf '%s  %s\n%s  %s\n%s  %s\n%s  %s\n' "$PIN" "$SRC/$PYFILE" "$MAP_SHA" "$SRC/$MAP" "$DEP_SHA" "$SRC/$DEP" "$GDEP_SHA" "$SRC/$GDEP" | sha256sum -c -
    mkdir -p "$ROOT"; exec 9>"$ROOT/.launch.lock"; flock -n 9
    if test -s "$ROOT/latest_run.txt"; then
        OLD=$(cat "$ROOT/latest_run.txt"); MP=$(cat "$ROOT/$OLD/monitor.pid" 2>/dev/null || echo 0)
        if [[ "$MP" =~ ^[1-9][0-9]*$ ]] && ps -p "$MP" -o args= | grep -Fq "$OLD"; then
            echo "Monitor anterior ativo: $OLD"; exit 2
        fi
    fi
    RUN=$(date +%Y%m%d_%H%M%S); D="$ROOT/$RUN"; mkdir -m700 "$D"
    printf '%s\n' "$RUN" >"$ROOT/latest_run.txt"
    for MH in bureta pipeta; do
        echo "=== QUEUE $MH ==="
        REM="pid_v5h_exec_$RUN"
        if "${SSH[@]}" "$MH" "umask 077; mkdir -m700 \$HOME/$REM" && \
            "${SCP[@]}" "$SELF" "$SRC/$PYFILE" "$SRC/$MAP" "$SRC/$DEP" "$SRC/$GDEP" "$MH:$REM/" && \
            "${SSH[@]}" "$MH" "umask 077; nohup bash \$HOME/$REM/$(basename "$SELF") worker '$RUN' '$PIN' </dev/null >\$HOME/pid_v5h_${MH}_${RUN}.log 2>&1 & echo \$!" >"$D/$MH.pid"; then
            echo "$MH PID=$(cat "$D/$MH.pid")"
        else
            echo "LAUNCH_FAILED $MH"; touch "$D/$MH.launch_failed"
        fi
    done
    flock -u 9; exec 9>&-
    nohup bash "$SELF" monitor "$RUN" </dev/null >"$D/monitor.log" 2>&1 &
    MP=$!; echo "$MP" >"$D/monitor.pid"
    echo "RUN=$RUN monitor=$MP resultados=$D"
    echo 'Fila: aguarda processamentos anteriores por host. Consultas a cada 5 min; Ctrl+C fecha somente visualizacao.'
    tail --pid="$MP" -n 40 -F "$D/monitor.log"
    ;;
monitor|collect)
    test "$H" = bequer
    RUN=${2:-$(cat "$ROOT/latest_run.txt")}; [[ "$RUN" =~ ^[0-9]{8}_[0-9]{6}$ ]]
    D="$ROOT/$RUN"; test -d "$D"
    N=600; if [[ "$1" == collect ]]; then N=1; fi
    exec 8>"$D/.monitor.lock"
    if [[ "$1" == monitor ]]; then flock -n 8; fi
    exec 7>"$D/.collect.lock"
    for ((i=1;i<=N;i++)); do
        flock -w 180 7
        echo "=== V5H $RUN $(date -Iseconds) ==="
        DONE=0
        for MH in bureta pipeta; do
            echo "========== $MH =========="
            if test -f "$D/$MH.launch_failed"; then echo LAUNCH_FAILED; DONE=$((DONE+1)); continue; fi
            PID=$(cat "$D/$MH.pid" 2>/dev/null || echo 0)
            if X=$("${SSH[@]}" "$MH" "bash -s -- '$RUN' '$PID'" <<'EOF'
set -u
H=$(hostname -s); RUN="$1"; PID="$2"
date -Iseconds
OUT="/var/tmp/erlen_v5h_${H}_ferre"
if test -s "$OUT/status.json"; then cat "$OUT/status.json"; fi
echo "=== AUDITORIA ==="
if test -s "$OUT/audit_status.json"; then cat "$OUT/audit_status.json"; fi
free -h | grep -E 'Mem|Swap'
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -12 "$HOME/pid_v5h_${H}_${RUN}.log" 2>/dev/null || true
if test -s "$HOME/pid_v5h_${H}_${RUN}_FIM.txt"; then
    head -1 "$HOME/pid_v5h_${H}_${RUN}_FIM.txt"; echo __FINISHED__
elif [[ "$PID" =~ ^[0-9]+$ ]] && ps -p "$PID" -o args= | grep -Fq "$RUN"; then echo __ACTIVE__
else echo __NO_EXECUTOR__; fi
EOF
); then
                printf '%s\n' "$X"
                if grep -q __FINISHED__ <<<"$X"; then
                    ok=1
                    for ext in FIM.txt resultados.tar.gz; do
                        F="pid_v5h_${MH}_${RUN}_$ext"; T="$D/$F.incoming"
                        if "${SCP[@]}" "$MH:$F" "$T"; then
                            if [[ "$ext" == resultados.tar.gz ]] && ! tar -tzf "$T" >/dev/null; then ok=0; rm -f "$T"; else mv "$T" "$D/$F"; fi
                        else ok=0; fi
                    done
                    "${SCP[@]}" "$MH:pid_v5h_${MH}_${RUN}.log" "$D/" || true
                    if ((ok)); then
                        DONE=$((DONE+1))
                        if ! test -f "$D/$MH.notified"; then
                            touch "$D/$MH.notified"; printf '\a=== %s V5H ENCERRADA / COLETADA ===\n' "$MH"
                        fi
                    else
                        echo 'Encerrada, pacote pendente ou exportacao falhou: confira FIM.'
                        if test -s "$D/pid_v5h_${MH}_${RUN}_FIM.txt" && grep -Eq 'exportacao=[1-9][0-9]*' "$D/pid_v5h_${MH}_${RUN}_FIM.txt"; then DONE=$((DONE+1)); fi
                    fi
                elif grep -q __NO_EXECUTOR__ <<<"$X"; then
                    if test -f "$D/$MH.missing"; then
                        echo 'SEM EXECUTOR E SEM FIM: nao concluido'; DONE=$((DONE+1)); "${SCP[@]}" "$MH:pid_v5h_${MH}_${RUN}.log" "$D/" || true
                    else touch "$D/$MH.missing"; fi
                else rm -f "$D/$MH.missing"; fi
            else echo SSH_INDISPONIVEL; fi
        done
        if (( DONE==2 )); then
            echo "=== FILA FINAL: CONSOLIDACAO DOS RELATORIOS ==="
            python3 "$SRC/suslabx_pid_v5h_resumo.py" "$D" "$RUN" || echo "RESUMO_PENDENTE: verificar arquivos FIM"
            echo "=== MONITOR ENCERRADO $D ==="; ls -lh "$D"/*tar.gz "$D"/resumo_fila.json 2>/dev/null || true; exit 0
        fi
        flock -u 7
        if (( i<N )); then sleep 300; fi
    done
    echo "=== CONSULTA ENCERRADA: $D ==="
    ;;
*) echo "Uso: $0 start SHA256 | collect [RUN] | monitor [RUN]"; exit 2 ;;
esac
