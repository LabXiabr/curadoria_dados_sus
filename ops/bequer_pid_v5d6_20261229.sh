#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = bequer
ROOT="$HOME/Downloads/erlen_pid_v5d6"
mkdir -p "$ROOT"
BASE=run_pid_v5d6_20261229.sh
PIN=bb6f2193b7af61fe48029349d33a6a901e2aa58549cb3648e8a26a52fcce3f25
REF=84a4b7bddc972fd091870d424aa3ee734bdbb9ed
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
HST=(bureta pipeta)
resolve_run() {
    local run="${1:-}"
    if [[ -z "$run" ]]; then run=$(cat "$ROOT/latest_run.txt"); fi
    [[ "$run" =~ ^[0-9]{8}_[0-9]{6}$ ]] || return 2
    printf '%s\n' "$run"
}
copy_one() {
    local h="$1" name="$2" dst="$3"
    if "${SCP[@]}" "$h:$name" "$dst/$name.incoming"; then
        if [[ "$name" == *.tar.gz ]]; then
            tar -tzf "$dst/$name.incoming" >/dev/null || return 1
        fi
        mv -f "$dst/$name.incoming" "$dst/$name"
        ls -lh "$dst/$name"
    else
        return 1
    fi
}
remote_status() {
    local h="$1" run="$2" pid="$3"
    "${SSH[@]}" "$h" "bash -s -- '$run' '$pid'" <<'EOF'
set -u
H=$(hostname -s); RUN="$1"; PID="$2"
date -Iseconds
python3 - "$H" <<'PY'
import json,sys
from pathlib import Path
h=sys.argv[1]
dirs=[f'/var/tmp/erlen_v5d5_{h}_ferre',f'/var/tmp/erlen_v5d6_{h}_ferre']
if h=='bureta':dirs.append('/var/tmp/erlen_v5d6_fusion_ferre')
for d in dirs:
    p=Path(d)/'status.json'
    if not p.is_file():continue
    try:
        data=json.loads(p.read_text())
        keys=['status','mode','stage','active','people_done','people_planned','done','planned','experiments_done','experiments_planned','cal_completed','elapsed_minutes','reason','error_type']
        print(Path(d).name,json.dumps({k:data[k] for k in keys if k in data},ensure_ascii=False))
    except (OSError,ValueError) as e:print('STATUS_READ_RETRY',p.name,type(e).__name__)
PY
free -h | awk '/Mem.:|Mem:|Swap:/{print}'
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -3 "$HOME/pid_v5d6_${H}_${RUN}.log" 2>/dev/null || true
if test -s "$HOME/pid_v5d6_${H}_${RUN}_FIM.txt"; then
    head -2 "$HOME/pid_v5d6_${H}_${RUN}_FIM.txt"
    echo '__ERLEN_FINISHED__'
elif [[ "$PID" =~ ^[0-9]+$ ]] && ps -p "$PID" -o args= 2>/dev/null | grep -Fq "$RUN"; then
    echo '__ERLEN_ACTIVE__'
else
    echo '__ERLEN_NO_EXECUTOR__'
fi
EOF
}
collect_host() {
    local h="$1" run="$2" dst="$3" rc=0
    copy_one "$h" "pid_v5d6_${h}_${run}_FIM.txt" "$dst" || rc=1
    copy_one "$h" "pid_v5d6_${h}_${run}.log" "$dst" || rc=1
    # Pack functions export only named aggregate reports; no private files.
    copy_one "$h" "pid_v5d5_${h}_resultados_20261228.tar.gz" "$dst" || true
    copy_one "$h" "pid_v5d6_${h}_${run}_resultados.tar.gz" "$dst" || true
    if [[ "$h" == bureta ]]; then
        copy_one "$h" "pid_v5d6_fusion_${run}_resultados.tar.gz" "$dst" || true
    fi
    # If FIM says the local export succeeded, ensure we really retrieved it.
    local f="$dst/pid_v5d6_${h}_${run}_FIM.txt"
    if [[ -s "$f" ]]; then
        if grep -Eq ' exportacao=0 ' "$f" && ! test -s "$dst/pid_v5d6_${h}_${run}_resultados.tar.gz"; then rc=1; fi
        if [[ "$h" == bureta ]] && grep -Eq ' fusion_exportacao=0 ' "$f" && grep -Fq "$run"_resultados.tar.gz "$f" && grep -Fq "pid_v5d6_fusion_${run}" "$f" && ! test -s "$dst/pid_v5d6_fusion_${run}_resultados.tar.gz"; then rc=1; fi
    fi
    return "$rc"
}
case "${1:-start}" in
start)
    exec 9>"$ROOT/.start.lock"; flock -n 9
    RUN=$(date +%Y%m%d_%H%M%S); DIR="$ROOT/$RUN"
    mkdir -m700 "$DIR"
    printf '%s\n' "$RUN" > "$ROOT/latest_run.txt"
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$BASE" -o "$DIR/$BASE"
    (cd "$DIR"; printf '%s  %s\n' "$PIN" "$BASE" | sha256sum -c -)
    for H in "${HST[@]}"; do
        echo "=== START $H ==="
        if "${SCP[@]}" "$DIR/$BASE" "$H:$BASE" &&
            "${SSH[@]}" "$H" "umask 077; cd \"\$HOME\"; printf '%s  %s\\n' '$PIN' '$BASE' | sha256sum -c - >&2 || exit 2; nohup bash \"\$HOME/$BASE\" '$RUN' </dev/null >\"\$HOME/pid_v5d6_${H}_${RUN}.log\" 2>&1 & echo \$!" > "$DIR/$H.pid"; then
            echo "$H PID: $(cat "$DIR/$H.pid")"
        else
            echo "LAUNCH_FAILED $H"; touch "$DIR/$H.launch_failed"
        fi
    done
    # Release start lock before monitor is spawned.
    flock -u 9; exec 9>&-
    SELF=$(readlink -f "$0")
    nohup bash "$SELF" monitor "$RUN" </dev/null > "$DIR/monitor.log" 2>&1 &
    MP=$!
    printf '%s\n' "$MP" > "$DIR/monitor.pid"
    echo "RUN=$RUN; monitor=$MP; resultados=$DIR"
    echo 'Ctrl+C encerra somente a visualizacao, nao os executores.'
    tail --pid="$MP" -n 40 -F "$DIR/monitor.log"
    ;;
monitor|collect)
    RUN=$(resolve_run "${2:-}"); DIR="$ROOT/$RUN"; test -d "$DIR"
    MAX=720; [[ "$1" != collect ]] || MAX=1
    exec 8>"$DIR/.monitor.lock"
    if [[ "$1" == monitor ]]; then flock -n 8 || exit 2; fi
    for ((I=1;I<=MAX;I++)); do
        printf '\n=== V5D.6 %s ===\n' "$(date -Iseconds)"
        DONE=0
        for H in "${HST[@]}"; do
            echo "========== $H =========="
            if test -f "$DIR/$H.launch_failed"; then echo 'LAUNCH_FAILED'; DONE=$((DONE+1)); continue; fi
            if test -f "$DIR/$H.collected"; then echo 'RESULTADOS COLETADOS'; DONE=$((DONE+1)); continue; fi
            if [[ "$1" == monitor ]] && test -f "$DIR/$H.dead"; then echo 'SEM EXECUTOR E SEM FIM'; DONE=$((DONE+1)); continue; fi
            PID=$(cat "$DIR/$H.pid" 2>/dev/null || echo 0)
            if X=$(remote_status "$H" "$RUN" "$PID"); then
                printf '%s\n' "$X"
                if grep -q '__ERLEN_FINISHED__' <<< "$X"; then
                    if collect_host "$H" "$RUN" "$DIR"; then
                        touch "$DIR/$H.collected"
                        printf '\a=== %s ENCERRADA: pacotes coletados ===\n' "$H"
                        DONE=$((DONE+1))
                    else
                        echo 'Exportacao/coleta pendente: nova tentativa'
                    fi
                elif grep -q '__ERLEN_NO_EXECUTOR__' <<< "$X"; then
                    if test -f "$DIR/$H.missing"; then
                        echo "ATENCAO: $H sem executor e sem FIM (nao e sucesso)"
                        copy_one "$H" "pid_v5d6_${H}_${RUN}.log" "$DIR" || true
                        copy_one "$H" "pid_v5d6_${H}_${RUN}_resultados.tar.gz" "$DIR" || true
                        # Stop monitoring a dead worker, but preserve checkpoints.
                        touch "$DIR/$H.dead"
                        DONE=$((DONE+1))
                    else
                        touch "$DIR/$H.missing"
                    fi
                else
                    rm -f "$DIR/$H.missing"
                fi
            else
                echo "SSH indisponivel: nova tentativa"
            fi
        done
        if (( DONE==2 )); then
            echo "=== MONITOR ENCERRADO: $DIR ==="
            ls -lh "$DIR"/*.tar.gz 2>/dev/null || true
            exit 0
        fi
        if (( I<MAX )); then sleep 60; fi
    done
    echo "Monitor concluido (ou limite): $DIR"
    ;;
*) echo "Uso: $0 start|collect [RUN]|monitor [RUN]"; exit 2 ;;
esac
