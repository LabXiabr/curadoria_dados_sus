#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

HOST="$(hostname -s)"
DIR="$HOME/pid_v5b_distribuido_exec"
ARQ=suslabx_pid_v5c_fechamento.py
REF=fee995e2c59810f2dba6b4921b3b4395d9bb00fa
HASH=7099a2d57026d5d3768c2a404797e7aeda6596b497c0f73a298b358ba358ab9d
REMOTE=ferre@192.168.88.11
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
mode="${1:-launch}"

test -d "$DIR"
cd "$DIR"
verify_code() {
    printf '%s  %s\n' "$HASH" "$ARQ" | sha256sum -c -
    sha256sum -c SHA256SUMS
}
if [[ "$mode" == worker ]]; then
    case "$HOST" in
        bureta) PY="$HOME/.venvs/suslabx-identidade/bin/python"
            OUT=/dados/abertos/suslabx/state/identity/pid_v5c_20261228
            BUDGET=540; HARD=570; THREADS=8; MEMORY=20GB
            RUN=(timeout --signal=INT --kill-after=120s "${HARD}m") ;;
        pipeta) PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"
            OUT=/var/tmp/erlen_v5c_pipeta_ferre
            BUDGET=240; HARD=270; THREADS=4; MEMORY=12GB
            RUN=(nice -n 10 taskset -c 0-5 timeout --signal=INT --kill-after=120s "${HARD}m") ;;
        *) echo 'Host invalido'; exit 2 ;;
    esac
    PACK="$HOME/pid_v5c_${HOST}_resultados_20261228.tar.gz"
    END="$HOME/pid_v5c_${HOST}_FIM_20261228.txt"
    exec 9> .v5c_worker.lock
    flock -n 9 || { echo 'V5C ja ativo'; exit 2; }
    if pgrep -af '[p]ython.*suslabx_pid_v5[ab]_(integral|sp_fast|overnight|distribuido)\.py'; then
        echo 'Ainda ha processamento V5A/V5B ativo'; exit 2
    fi
    test -x "$PY"
    verify_code
    finish() {
        rc=$?; trap - EXIT; set +e; prc=1
        if test -s "$OUT/status.json"; then
            "$PY" -u "$ARQ" "pack-$HOST" --archive "$PACK"; prc=$?
        fi
        {
            echo "=== ERLEN_PID V5C $HOST ENCERRADA: executor=$rc exportacao=$prc ==="
            date -Iseconds
            test ! -s "$OUT/status.json" || cat "$OUT/status.json"
            test ! -s "$PACK" || ls -lh "$PACK"
            echo '=== FIM ==='
        } | tee "$END.tmp"
        mv "$END.tmp" "$END"
        if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
            printf '\n\a=== V5C %s ENCERRADA (%s). Consulte %s ===\n' "$HOST" "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
        fi
        if (( rc == 0 && prc != 0 )); then rc=$prc; fi
        exit "$rc"
    }
    trap finish EXIT
    "$PY" -m py_compile "$ARQ"
    "$PY" -u "$ARQ" self-test
    echo "=== INICIO V5C $HOST: $BUDGET minutos ==="
    date
    "${RUN[@]}" "$PY" -u "$ARQ" "$HOST" --budget-min "$BUDGET" --ml-threads "$THREADS" --memory "$MEMORY" --archive "$PACK"
    exit 0
fi

test "$mode" = launch
test "$HOST" = bureta
exec 8> .v5c_launch.lock
flock -n 8 || { echo 'Launcher ja ativo'; exit 2; }
curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$ARQ.download"
printf '%s  %s\n' "$HASH" "$ARQ.download" | sha256sum -c -
mv "$ARQ.download" "$ARQ"
verify_code
"$HOME/.venvs/suslabx-identidade/bin/python" -u "$ARQ" self-test

# Do not block useful local processing if pipeta is temporarily unavailable.
# Transfer only the new code and this launcher; reuse its existing DEV bundle.
SELF="$(realpath "$0")"
if "${SSH[@]}" "$REMOTE" 'test "$(hostname -s)" = pipeta && test -x "$HOME/.venvs/erlen-v5b-distribuido/bin/python" && test -d /var/tmp/erlen_v5b_dev_bundle_ferre && test -s /var/tmp/erlen_v5b_pipeta_ferre/manifest.json' &&
    rsync -a --chmod=F600 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$ARQ" "$REMOTE:pid_v5b_distribuido_exec/" &&
    rsync -a --chmod=F700 -e 'ssh -o BatchMode=yes -o ConnectTimeout=10' "$SELF" "$REMOTE:pid_v5b_distribuido_exec/run_pid_v5c_20261228.sh" &&
    "${SSH[@]}" "$REMOTE" 'cd "$HOME/pid_v5b_distribuido_exec"; nohup bash run_pid_v5c_20261228.sh worker </dev/null > "$HOME/pid_v5c_pipeta_20261228.log" 2>&1 & echo "PIPETA_PID $!"'; then
    echo '=== PIPETA V5C disparada; conferir log remoto ==='
else
    echo '=== AVISO: PIPETA nao iniciou; BURETA prossegue independentemente ==='
fi
bash "$SELF" worker
