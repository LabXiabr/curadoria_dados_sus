#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = bequer
ROOT="$HOME/Downloads/erlen_pid_fila"
mkdir -p "$ROOT"
BASE=run_pid_queue_20261229.sh
REF=96e9797ba4c0e1736c7603d87bfa8c1fd42478cd
PIN=67be52ac00874628242086b25eb77e1ecf5f65c3a525039f2e1a09464852a486
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
HOSTS=(bureta pipeta)
run_id() {
    local r="${1:-}"
    if [[ -z "$r" ]]; then r=$(cat "$ROOT/latest_run.txt"); fi
    [[ "$r" =~ ^[0-9]{8}_[0-9]{6}$ ]] || return 2
    echo "$r"
}
copy_file() {
    local h="$1" src="$2" dst="$3"
    local tmp="$dst.incoming.$$"
    if "${SCP[@]}" "$h:$src" "$tmp"; then
        if [[ "$dst" == *.tar.gz ]]; then tar -tzf "$tmp" >/dev/null || return 1; fi
        mv "$tmp" "$dst"
    else
        return 1
    fi
}
inspect() {
    local h="$1" r="$2" pid="$3"
    "${SSH[@]}" "$h" "bash -s -- '$r' '$pid'" <<'EOF'
set -u
H=$(hostname -s); RUN="$1"; PID="$2"
date -Iseconds
if test -f "$HOME/erlen_queue_$RUN/status.json"; then
    echo "QUEUE:"; cat "$HOME/erlen_queue_$RUN/status.json"; echo
    echo 'STAGES:'; tail -8 "$HOME/erlen_queue_$RUN/stages.tsv"
fi
python3 - "$H" <<'PY'
import json,sys
from pathlib import Path
h=sys.argv[1]
ds=[f'/var/tmp/erlen_v5d{k}_{h}_ferre' for k in (5,6,7,8)]
if h=='bureta':ds.extend(['/var/tmp/erlen_v5d6_fusion_ferre','/var/tmp/erlen_v5d7_fusion_ferre'])
for d in ds:
    p=Path(d)/'status.json'
    if not p.is_file():continue
    try:
        j=json.loads(p.read_text())
        keys=('status','stage','active','people_done','people_planned','done','planned','cal_completed','reason','elapsed_minutes')
        print(Path(d).name,json.dumps({x:j[x] for x in keys if x in j},ensure_ascii=False))
    except (OSError,ValueError):print('STATUS_RETRY',p.name)
PY
free -h | awk '/Mem.:|Mem:|Swap:/{print}'
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -7 "$HOME/erlen_queue_${H}_${RUN}.log" 2>/dev/null || true
if test -s "$HOME/erlen_queue_${H}_${RUN}_FIM.txt"; then
    head -1 "$HOME/erlen_queue_${H}_${RUN}_FIM.txt"; echo '__QUEUE_FINISHED__'
elif [[ "$PID" =~ ^[0-9]+$ ]] && ps -p "$PID" -o args= | grep -Fq "$RUN"; then
    echo '__QUEUE_ACTIVE__'
else
    echo '__QUEUE_NO_EXECUTOR__'
fi
EOF
}
collect_host() {
    local h="$1" r="$2" dir="$3" finished="$4" rc=0 files n
    copy_file "$h" "erlen_queue_$r/status.json" "$dir/${h}_status.json" || true
    copy_file "$h" "erlen_queue_$r/stages.tsv" "$dir/${h}_stages.tsv" || true
    files=$("${SSH[@]}" "$h" "find \"\$HOME\" -maxdepth 1 -type f -name 'erlen_queue_${h}_${r}_*.tar.gz' -printf '%f\\n'") || return 1
    while IFS= read -r n; do
        [[ -n "$n" ]] || continue
        [[ "$n" =~ ^erlen_queue_${h}_${r}_[A-Z0-9_]+\.tar\.gz$ ]] || continue
        if ! test -s "$dir/$n"; then
            if copy_file "$h" "$n" "$dir/$n"; then ls -lh "$dir/$n"; else rc=1; fi
        fi
    done <<< "$files"
    if [[ "$finished" == YES ]]; then
        copy_file "$h" "erlen_queue_${h}_${r}_FIM.txt" "$dir/erlen_queue_${h}_${r}_FIM.txt" || rc=1
        copy_file "$h" "erlen_queue_${h}_${r}.log" "$dir/erlen_queue_${h}_${r}.log" || rc=1
    fi
    return "$rc"
}
case "${1:-start}" in
start)
    exec 9>"$ROOT/.start.lock"; flock -n 9
    if test -s "$ROOT/latest_run.txt"; then
        OLD=$(run_id); MP=$(cat "$ROOT/$OLD/monitor.pid" 2>/dev/null || echo 0)
        if [[ "$MP" =~ ^[1-9][0-9]*$ ]] && ps -p "$MP" -o args= | grep -Fq "$OLD"; then
            echo 'Fila anterior com monitor ativo. Use collect ou pause.'; exit 2
        fi
    fi
    RUN=$(date +%Y%m%d_%H%M%S); D="$ROOT/$RUN"; mkdir -m700 "$D"
    printf '%s\n' "$RUN" > "$ROOT/latest_run.txt"
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$BASE" -o "$D/$BASE"
    (cd "$D"; printf '%s  %s\n' "$PIN" "$BASE" | sha256sum -c -)
    for H in "${HOSTS[@]}"; do
        echo "=== QUEUE $H ==="
        if "${SCP[@]}" "$D/$BASE" "$H:$BASE" &&
            "${SSH[@]}" "$H" "umask 077; cd \"\$HOME\"; printf '%s  %s\\n' '$PIN' '$BASE' | sha256sum -c - >&2 || exit 2; nohup bash \"\$HOME/$BASE\" '$RUN' </dev/null >\"\$HOME/erlen_queue_${H}_${RUN}.log\" 2>&1 & echo \$!" > "$D/$H.pid"; then
            echo "$H PID=$(cat "$D/$H.pid")"
        else
            echo "LAUNCH_FAILED $H"; touch "$D/$H.launch_failed"
        fi
    done
    flock -u 9; exec 9>&-
    nohup bash "$(readlink -f "$0")" monitor "$RUN" </dev/null >"$D/monitor.log" 2>&1 &
    MP=$!; printf '%s\n' "$MP" >"$D/monitor.pid"
    echo "RUN=$RUN monitor=$MP resultados=$D"
    echo 'Consultas a cada 30 min. Ctrl+C apenas fecha a visualizacao.'
    tail --pid="$MP" -n 30 -F "$D/monitor.log"
    ;;
monitor|collect)
    RUN=$(run_id "${2:-}"); D="$ROOT/$RUN"; test -d "$D"
    MAX=76; [[ "$1" != collect ]] || MAX=1
    exec 8>"$D/.monitor.lock"
    if [[ "$1" == monitor ]]; then flock -n 8; fi
    for ((i=1;i<=MAX;i++)); do
        echo "=== FILA $RUN $(date -Iseconds) ==="
        DONE=0
        for H in "${HOSTS[@]}"; do
            echo "========== $H =========="
            if test -f "$D/$H.launch_failed"; then echo LAUNCH_FAILED; DONE=$((DONE+1)); continue; fi
            if [[ "$1" == monitor ]] && test -f "$D/$H.collected"; then echo COLETADO; DONE=$((DONE+1)); continue; fi
            if [[ "$1" == monitor ]] && test -f "$D/$H.dead"; then echo SEM_FIM; DONE=$((DONE+1)); continue; fi
            PID=$(cat "$D/$H.pid" 2>/dev/null || echo 0)
            if X=$(inspect "$H" "$RUN" "$PID"); then
                printf '%s\n' "$X"
                if grep -q '__QUEUE_FINISHED__' <<<"$X"; then
                    if collect_host "$H" "$RUN" "$D" YES; then
                        touch "$D/$H.collected"; DONE=$((DONE+1))
                        printf '\a=== %s FILA ENCERRADA: confira FIM e stages.tsv ===\n' "$H"
                    fi
                else
                    collect_host "$H" "$RUN" "$D" NO || true
                    if grep -q '__QUEUE_NO_EXECUTOR__' <<<"$X"; then
                        if test -f "$D/$H.missing"; then
                            echo "ATENCAO $H sem executor e sem FIM (nao e sucesso)"
                            copy_file "$H" "erlen_queue_${H}_${RUN}.log" "$D/erlen_queue_${H}_${RUN}.log" || true
                            touch "$D/$H.dead"; DONE=$((DONE+1))
                        else touch "$D/$H.missing"; fi
                    else rm -f "$D/$H.missing"; fi
                fi
            else echo SSH_INDISPONIVEL; fi
        done
        if (( DONE==2 )); then
            echo "=== MONITOR ENCERRADO $D ==="; ls -lh "$D"/*.tar.gz 2>/dev/null || true; exit 0
        fi
        if (( i<MAX )); then sleep 1800; fi
    done
    echo "Fim da consulta (ou limite de monitor), $D"
    ;;
pause)
    RUN=$(run_id "${2:-}")
    for H in "${HOSTS[@]}"; do
        if "${SSH[@]}" "$H" "test -d \"\$HOME/erlen_queue_$RUN\" && touch \"\$HOME/erlen_queue_$RUN/STOP_BEFORE_NEXT\""; then
            echo "$H: pausa solicitada antes da proxima etapa."
        else echo "$H: pausa NAO confirmada"; fi
    done
    ;;
*) echo "Uso: $0 start|collect [RUN]|pause [RUN]|monitor [RUN]"; exit 2 ;;
esac
