#!/usr/bin/env bash
# Launch from bureta; one run per host, no production changes.
set -Eeuo pipefail
umask 077
HOST="$(hostname -s)"
DIR="$HOME/pid_v5b_distribuido_exec"
ARQ=suslabx_pid_v5d_shamam.py
REF=3fffff3d35d3625a18b337fe0c4bb0533d55ce12
HASH=90dc51118cac3f0417c2260927d08bd27dc99cc46da4331b64c1823f03b846d4
REMOTE=ferre@192.168.88.11
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
BUNDLE=/var/tmp/erlen_v5d_bundle_ferre
BASE=/dados/abertos/suslabx/state/identity/pid_v5d_20261228
PIPE=/var/tmp/erlen_v5d_pipeta_ferre
MODE="${1:-launch}"
cd "$DIR"
verify() {
    printf '%s  %s\n' "$HASH" "$ARQ" | sha256sum -c -
    sha256sum -c SHA256SUMS
}
wait_busy() {
    local until=$((SECONDS+43200))
    while pgrep -af '[p]ython.*suslabx_pid_v5[abc]_(integral|sp_fast|overnight|distribuido|fechamento)\.py'; do
        echo 'V5A/B/C ativa; V5D em fila, nova verificacao em 120s.'
        (( SECONDS < until )) || return 75
        sleep 120
    done
}
finish() {
    local rc=$? prc=1
    trap - EXIT; set +e
    if test -s "$OUT/status.json"; then
        "$PY" -u "$ARQ" pack --uf "$UF" --output "$OUT" --archive "$PACK"; prc=$?
    fi
    {
        printf '=== V5D %s ENCERRADA: executor=%s exportacao=%s ===\n' "$HOST" "$rc" "$prc"
        date -Iseconds
        test ! -s "$OUT/status.json" || cat "$OUT/status.json"
        test ! -s "$PACK" || ls -lh "$PACK"
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv "$END.tmp" "$END"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5D %s ENCERRADA (%s). Consulte %s ===\n' "$HOST" "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    if (( rc == 0 && prc != 0 )); then rc=$prc; fi
    exit "$rc"
}
if [[ "$HOST" == bureta ]]; then
    PY="$HOME/.venvs/suslabx-identidade/bin/python"
    OUT="$BASE/SP"; UF=SP
elif [[ "$HOST" == pipeta ]]; then
    PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"
    OUT="$PIPE"; UF=GO
else
    echo 'Host invalido'; exit 2
fi
PACK="$HOME/pid_v5d_${HOST}_resultados_20261228.tar.gz"
END="$HOME/pid_v5d_${HOST}_FIM_20261228.txt"
test -x "$PY"
exec 9> .v5d_worker.lock
flock -n 9 || { echo 'V5D ja ativa'; exit 2; }
trap finish EXIT
rm -f "$END"
wait_busy
if [[ "$MODE" == worker ]]; then
    test "$HOST" = pipeta
    verify
    "$PY" -m py_compile "$ARQ"
    "$PY" -u "$ARQ" self-test
    echo '=== V5D GO PIPETA (420 minutos; 4 threads, afinidade 6 CPUs, RAM 12GB SQL) ==='
    date
    nice -n 10 taskset -c 0-5 timeout --signal=INT --kill-after=120s 430m \
       "$PY" -u "$ARQ" worker --uf GO --lane LONG --output "$OUT" \
        --budget-min 420 --ml-threads 4 --sql-threads 2 --memory 12GB --max-rss-gib 20 --min-free-gib 6
    exit 0
fi
test "$MODE" = launch
test "$HOST" = bureta
# Deadline starts only when the prior scheduled work has exited.
START=$SECONDS
curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$ARQ.download"
printf '%s  %s\n' "$HASH" "$ARQ.download" | sha256sum -c -
mv "$ARQ.download" "$ARQ"
verify
"$PY" -m py_compile "$ARQ"
"$PY" -u "$ARQ" self-test

echo '=== PREPARACAO GO: dados privados filtrados DEV; sem reserva ==='
if "${SSH[@]}" "$REMOTE" 'test "$(hostname -s)" = pipeta && test -x "$HOME/.venvs/erlen-v5b-distribuido/bin/python" && test -s /var/tmp/erlen_v5b_dev_bundle_ferre/bundle.json' &&
    timeout --signal=INT --kill-after=120s 100m "$PY" -u "$ARQ" prepare --uf GO --lane LONG \
       --output "$BASE/GO_PREP" --budget-min 95 --memory 12GB --ml-threads 4 --sql-threads 2 --max-rss-gib 21 &&
    "${SSH[@]}" "$REMOTE" 'umask 077; mkdir -p /var/tmp/erlen_v5d_bundle_ferre/GO/LONG' &&
    rsync -a --chmod=D700,F600 --partial-dir=.partial --timeout=120 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' \
       --include='bundle.json' --include='anchors.parquet' --include='targets_*.parquet' \
       --include='meta_*.parquet' --include='mask_*.parquet' --include='amostragem.tsv' --include='campos_nativos.tsv' \
       --exclude='*' "$BUNDLE/GO/LONG/" "$REMOTE:$BUNDLE/GO/LONG/" &&
    rsync -a --chmod=F600 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$ARQ" "$REMOTE:pid_v5b_distribuido_exec/" &&
    rsync -a --chmod=F700 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$(realpath "$0")" "$REMOTE:pid_v5b_distribuido_exec/run_pid_v5d_20261228.sh" &&
    "${SSH[@]}" "$REMOTE" 'cd "$HOME/pid_v5b_distribuido_exec"; nohup bash run_pid_v5d_20261228.sh worker </dev/null > "$HOME/pid_v5d_pipeta_20261228.log" 2>&1 & echo "PIPETA_PID $!"'; then
    echo '=== GO PIPETA ENFILEIRADA/INICIADA ==='
else
    echo '=== AVISO GO: preflight/preparo/transferencia nao concluido; SP prossegue ==='
fi
# 8h total for bureta, including materialization and transfer, no competing
# heavyweight jobs. Resume same checkpoints if hard budget reached.
remaining() { echo "$((480 - (SECONDS-START)/60))"; }
R="$(remaining)"; (( R > 25 )) || exit 75
PREP=$((R-20)); (( PREP <= 180 )) || PREP=180
HARD=$((PREP+5))
echo "=== PREPARACAO SP: ate $PREP minutos ==="
timeout --signal=INT --kill-after=120s "${HARD}m" "$PY" -u "$ARQ" prepare --uf SP --lane LONG \
    --output "$OUT" --budget-min "$PREP" --memory 20GB --ml-threads 8 --sql-threads 2 --max-rss-gib 24
R="$(remaining)"; (( R > 5 )) || exit 75
HARD=$((R+3))
echo "=== V5D SP BURETA: $R minutos restantes ==="
timeout --signal=INT --kill-after=120s "${HARD}m" "$PY" -u "$ARQ" worker --uf SP --lane LONG --output "$OUT" \
    --budget-min "$R" --memory 20GB --ml-threads 8 --sql-threads 2 --max-rss-gib 24 --min-free-gib 5
