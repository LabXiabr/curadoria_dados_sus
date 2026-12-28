#!/usr/bin/env bash
# Bureta coordinates immutable cached work. Pipeta gets a smaller thermal tier.
set -Eeuo pipefail
umask 077
HOST="$(hostname -s)"
MODE="${1:-launch}"
DIR="$HOME/pid_v5b_distribuido_exec"
ARQ=suslabx_pid_v5d1_retomada.py
PARENT=suslabx_pid_v5d_shamam.py
REF=449bc4d6b0045c9f36678acfacfb7197b771ca22
HASH=bd4177750c47869a0f0a493ef226bfafa980ce6a95d407c8caa4d014517d950f
PARENT_HASH=38b6516fa01b5a90e65446f46378044cd6d59359ff10adf6890640c532f6f3d8
REMOTE=ferre@192.168.88.11
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
BASE=/dados/abertos/suslabx/state/identity/pid_v5d1_20261228
OLD_SP=/dados/abertos/suslabx/state/identity/pid_v5d_20261228/SP
OLD_GO=/var/tmp/erlen_v5d_pipeta_ferre
P_OUT=/var/tmp/erlen_v5d1_pipeta_ferre/GO
cd "$DIR"
if [[ "$HOST" == bureta && "$MODE" == launch ]]; then
    PY="$HOME/.venvs/suslabx-identidade/bin/python"; UF=SP; OUT="$BASE/SP"; OLD="$OLD_SP"
    TOTAL=480; ML_MAX=8
elif [[ "$HOST" == pipeta && "$MODE" == worker-go ]]; then
    PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; UF=GO; OUT="$P_OUT"; OLD="$OLD_GO"
    TOTAL=420; ML_MAX=4
else
    echo 'Host/modo invalido'; exit 2
fi
test -x "$PY"
PACK="$HOME/pid_v5d1_${HOST}_resultados_20261228.tar.gz"
END="$HOME/pid_v5d1_${HOST}_FIM_20261228.txt"
exec 9> .v5d_worker.lock
flock -n 9 || { echo 'V5D/V5D.1 ja ativa'; exit 2; }
finish() {
    rc=$?; trap - EXIT; set +e; prc=1
    if test -s "$OUT/status.json"; then
        "$PY" -u "$ARQ" pack --uf "$UF" --output "$OUT" --old-output "$OLD" --archive "$PACK"; prc=$?
    fi
    {
        printf '=== V5D.1 %s ENCERRADA: executor=%s exportacao=%s ===\n' "$HOST" "$rc" "$prc"
        date -Iseconds
        test ! -s "$OUT/status.json" || cat "$OUT/status.json"
        test ! -s "$PACK" || ls -lh "$PACK"
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv "$END.tmp" "$END"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5D.1 %s ENCERRADA (%s). Consulte %s ===\n' "$HOST" "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    (( rc != 0 || prc == 0 )) || rc="$prc"
    exit "$rc"
}
trap finish EXIT
rm -f "$END"
# No simultaneous earlier heavy work. Queue before starting the budget.
WAIT_END=$((SECONDS+43200))
while pgrep -af '[p]ython.*suslabx_pid_v5[abc]_(integral|sp_fast|overnight|distribuido|fechamento)\.py'; do
    (( SECONDS < WAIT_END )) || exit 75
    echo 'V5A/B/C ativa; aguardando 120s'; sleep 120
done
if [[ "$HOST" == bureta ]]; then
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$ARQ.download"
    printf '%s  %s\n' "$HASH" "$ARQ.download" | sha256sum -c -
    mv "$ARQ.download" "$ARQ"
fi
printf '%s  %s\n%s  %s\n' "$HASH" "$ARQ" "$PARENT_HASH" "$PARENT" | sha256sum -c -
sha256sum -c SHA256SUMS
"$PY" -m py_compile "$ARQ"
"$PY" -u "$ARQ" self-test
DEADLINE=$((SECONDS+TOTAL*60))
remaining() { echo "$(((DEADLINE-SECONDS)/60))"; }
# Re-evaluate machine at each stage. No sensor => lower CPU cap. If a stage
# stops with 75 for memory/temperature, wait and resume its verified checkpoints
# once if there is still time. A long C/SQL call cannot be throttled mid-call.
run_stage() {
    local mode="$1" want="$2" uf="$3" out="$4" old="$5"
    local stop=$((SECONDS+want*60)) deadline now R J ready mem threads shards rss attempt=0 rc
    (( stop <= DEADLINE )) || stop="$DEADLINE"
    while (( SECONDS+300 < stop )); do
        J="$("$PY" -u "$ARQ" resources)" || return 1
        echo "RESOURCE $HOST $mode $J"
        read -r ready threads mem shards rss < <("$PY" -c '
import json,sys
r=json.loads(sys.argv[1]);print(int(r["ready"]),r["ml_threads"],r["memory_gb"],r["profile_shards"],r["max_rss_gib"])
' "$J")
        if [[ "$ready" != 1 ]]; then
            echo 'RECURSOS TEMPORARIAMENTE INSUFICIENTES: aguarda 60s'
            sleep 60; continue
        fi
        R=$(((stop-SECONDS)/60))
        (( threads <= ML_MAX )) || threads="$ML_MAX"
        echo "=== STAGE $HOST $uf $mode / $R min / $threads ML / ${mem}GB SQL / $shards shards ==="
        run=(timeout --signal=INT --kill-after=120s "$((R+2))m" "$PY" -u "$ARQ" "$mode" --uf "$uf" --output "$out" --old-output "$old" --budget-min "$R" --memory "${mem}GB" --ml-threads "$threads" --sql-threads 1 --profile-shards "$shards" --max-rss-gib "$rss")
        if [[ "$HOST" == pipeta ]]; then run=(nice -n 10 "${run[@]}"); fi
        if "${run[@]}"; then return 0; else rc=$?; fi
        if (( rc != 75 || attempt >= 1 )); then return "$rc"; fi
        attempt=$((attempt+1)); echo 'RECURSO/ORCAMENTO: retomada unica se houver tempo'; sleep 120
    done
    return 75
}
completed() {
    local path="$1"
    "$PY" -c 'import json,sys;sys.exit(0 if json.load(open(sys.argv[1])).get("status")=="V5D1_COMPLETE" else 1)' "$path" 2>/dev/null
}
if [[ "$HOST" == pipeta ]]; then
    if completed "$OUT/status.json"; then echo 'GO V5D.1 ja concluida'; exit 0; fi
    run_stage audit "$TOTAL" GO "$OUT" "$OLD"
    exit 0
fi
# Dispatch GO to the machine already holding the immutable cache.
SELF="$(realpath "$0")"
REMOTE_STARTED=0
if "${SSH[@]}" "$REMOTE" 'test "$(hostname -s)" = pipeta && test -x "$HOME/.venvs/erlen-v5b-distribuido/bin/python" && test -s /var/tmp/erlen_v5d_pipeta_ferre/LONG/manifest.json' &&
    rsync -a --chmod=F600 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$ARQ" "$REMOTE:pid_v5b_distribuido_exec/" &&
    rsync -a --chmod=F700 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$SELF" "$REMOTE:pid_v5b_distribuido_exec/run_pid_v5d1_20261228.sh" &&
    "${SSH[@]}" "$REMOTE" 'cd "$HOME/pid_v5b_distribuido_exec"; nohup bash run_pid_v5d1_20261228.sh worker-go </dev/null > "$HOME/pid_v5d1_pipeta_20261228.log" 2>&1 & echo "GO_PIPETA_PID $!"'; then
    REMOTE_STARTED=1
    echo 'DISPATCH GO -> pipeta (recursos verificados a cada fase)'
else
    echo 'GO pipeta indisponivel; sera reavaliada no fim da etapa SP'
fi

RC=0
if completed "$OUT/status.json"; then
    echo 'SP V5D.1 ja concluida'
else
    R="$(remaining)"; PREP=$((R-60)); (( PREP <= 180 )) || PREP=180
    if (( PREP <= 10 )); then RC=75
    elif run_stage prepare-sp "$PREP" SP "$OUT" "$OLD"; then
        R="$(remaining)"; WB=$((R-45)); (( WB > 10 )) || WB="$R"
        if run_stage worker-sp "$WB" SP "$OUT" "$OLD"; then
            R="$(remaining)"
            if run_stage audit "$R" SP "$OUT" "$OLD"; then RC=0; else RC=$?; fi
        else RC=$?; fi
    else RC=$?; fi
fi
echo "=== SP terminou executor=$RC ==="
# Dynamic failover: if GO completed remotely, no transfer. If still running,
# don't duplicate or interrupt it. If stopped and time remains, move only the
# verified old model/pair checkpoints (never FIT/reserve/source) to bureta.
R="$(remaining)"
if (( R >= 25 )); then
    GOSTATE=$("${SSH[@]}" "$REMOTE" 'python3 - <<'"'"'PY'"'"'
import json
from pathlib import Path
p=Path("/var/tmp/erlen_v5d1_pipeta_ferre/GO/status.json")
try: print(json.loads(p.read_text()).get("status","UNKNOWN"))
except (OSError,ValueError): print("UNKNOWN")
PY' 2>/dev/null || true)
    if [[ "$GOSTATE" == V5D1_COMPLETE ]]; then
        echo 'GO concluida em pipeta'
    elif "${SSH[@]}" "$REMOTE" 'flock -n "$HOME/pid_v5b_distribuido_exec/.v5d_worker.lock" true' 2>/dev/null; then
        # Acquire shared lock on pipeta inside rsync, so a writer cannot race
        # a transfer. Keep all files mode 0600; exact SHA checked before load.
        GO_COPY=/var/tmp/erlen_v5d1_go_cache_bureta_ferre
        GO_OUT="$BASE/GO"
        mkdir -p "$GO_COPY" "$GO_OUT"; chmod 700 "$GO_COPY" "$GO_OUT"
        echo 'DISPATCH GO -> bureta (pipeta ociosa, tarefa pendente)'
        if rsync -a --chmod=D700,F600 --partial-dir=.partial --timeout=120 \
            --rsync-path='flock -sn /home/ferre/pid_v5b_distribuido_exec/.v5d_worker.lock rsync' \
            -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' \
            --include='/status.json' --include='/LONG/' --include='/LONG/manifest.json' --include='/LONG/*_candidatos.tsv' \
            --include='/LONG/representacoes.tsv' --include='/LONG/ranking.tsv' --include='/LONG/metricas*.tsv' \
            --include='/LONG/private/' --include='/LONG/private/GATE_LONG.joblib' --include='/LONG/private/GATE_LONG.json' \
            --include='/LONG/private/CAL_LONG.joblib' --include='/LONG/private/CAL_LONG.json' \
            --include='/LONG/private/*_model.joblib' --include='/LONG/private/*_model.json' --exclude='*' \
            "$REMOTE:$OLD_GO/" "$GO_COPY/"; then
            # Optional verified V5D.1 progress. Old and new checksums are
            # validated by the audit, including exactly matching environments.
            if "${SSH[@]}" "$REMOTE" "test -s '$P_OUT/manifest.json'"; then
                rsync -a --ignore-existing --chmod=D700,F600 --timeout=120 \
                    --rsync-path='flock -sn /home/ferre/pid_v5b_distribuido_exec/.v5d_worker.lock rsync' \
                    -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' \
                    --include='/manifest.json' --include='/private/' --include='/private/*_gate.json' --include='/private/*_gate.joblib' --exclude='*' \
                    "$REMOTE:$P_OUT/" "$GO_OUT/" || echo 'Retomada parcial GO nao transferida'
            fi
            R="$(remaining)"
            if run_stage audit "$R" GO "$GO_OUT" "$GO_COPY"; then GRC=0; else GRC=$?; fi
            "$PY" -u "$ARQ" pack --uf GO --output "$GO_OUT" --old-output "$GO_COPY" --archive "$HOME/pid_v5d1_go_bureta_resultados_20261228.tar.gz" || true
            echo "=== GO fallback encerrou executor=$GRC ==="
        else
            echo 'GO fallback nao transferido; preservado em pipeta'
        fi
    else
        echo 'GO pipeta ativa/indisponivel; nenhuma copia concorrente'
    fi
fi
exit "$RC"
