#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = pipeta
DIR="$HOME/pid_v5b_distribuido_exec"
PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"
ARQ=suslabx_pid_v5d2_open_set.py
REF=8709a18984e6c8f2bd5fae8392c9dcaeb739006b
HASH=cdc302930b8f19118edd799a11f82398adf693019cfe69c3def60919eb1e01e7
OUT=/var/tmp/erlen_v5d2_pipeta_ferre
PACK="$HOME/pid_v5d2_pipeta_resultados_20261228.tar.gz"
END="$HOME/pid_v5d2_pipeta_FIM_20261228.txt"
cd "$DIR"
test -x "$PY"
exec 9>.v5d_worker.lock
flock -n 9 || { echo 'V5D/V5D.1/V5D.2 ainda ativa'; exit 2; }
finish() {
    rc=$?; trap - EXIT; set +e
    prc=1
    if test -s "$OUT/status.json"; then
        "$PY" -u "$ARQ" pack --output "$OUT" --archive "$PACK"; prc=$?
    fi
    {
        echo "=== V5D.2 PIPETA ENCERRADA: executor=$rc exportacao=$prc ==="
        date -Iseconds
        test ! -s "$OUT/status.json" || cat "$OUT/status.json"
        test ! -s "$PACK" || ls -lh "$PACK"
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv "$END.tmp" "$END"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5D.2 PIPETA ENCERRADA (%s). Consulte %s ===\n' "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    (( rc != 0 || prc == 0 )) || rc="$prc"
    exit "$rc"
}
trap finish EXIT
rm -f "$END"
echo '=== PIPETA V5D.2 GO — DEV SEM RESERVA ==='
hostname
date -Iseconds
if pgrep -af '[p]ython.*suslabx_pid_v5[abcd].* (worker|audit|prepare-sp|worker-sp|pipeta)'; then
    echo 'Executor anterior ativo, aguarde sua conclusao'; exit 2
fi
curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$ARQ.download"
printf '%s  %s\n' "$HASH" "$ARQ.download" | sha256sum -c -
mv "$ARQ.download" "$ARQ"
sha256sum -c SHA256SUMS
printf '%s  %s\n%s  %s\n' \
    'bd4177750c47869a0f0a493ef226bfafa980ce6a95d407c8caa4d014517d950f' 'suslabx_pid_v5d1_retomada.py' \
    '38b6516fa01b5a90e65446f46378044cd6d59359ff10adf6890640c532f6f3d8' 'suslabx_pid_v5d_shamam.py' | sha256sum -c -
"$PY" -m py_compile "$ARQ"
"$PY" -u "$ARQ" self-test
DEADLINE=$((SECONDS+360*60))
CPUSET=$("$PY" -c 'import os; print(",".join(map(str,sorted(os.sched_getaffinity(0))[:6])))')
ATTEMPT=0
RC=75
while (( SECONDS+300 < DEADLINE )); do
    J=$("$PY" -u "$ARQ" resources)
    echo "RESOURCE $J"
    read -r READY THREADS < <("$PY" -c 'import json,sys; j=json.loads(sys.argv[1]);print(int(j["ready"]),j["ml_threads"])' "$J")
    if [[ "$READY" != 1 ]]; then
        echo 'Recursos/temperatura: aguarda 60s'; sleep 60; continue
    fi
    R=$(((DEADLINE-SECONDS)/60))
    (( THREADS <= 4 )) || THREADS=4
    echo "=== GO V5D.2: $R minutos, $THREADS threads, CPUs $CPUSET ==="
    if nice -n 10 taskset -c "$CPUSET" timeout --signal=INT --kill-after=90s "${R}m" \
        "$PY" -u "$ARQ" worker --output "$OUT" --budget-min "$R" --ml-threads "$THREADS" \
            --memory 8GB --min-free-gib 6 --max-rss-gib 18; then
        RC=0; break
    else
        RC=$?
    fi
    if (( RC != 75 || ATTEMPT >= 1 )); then break; fi
    ATTEMPT=$((ATTEMPT+1))
    echo 'Retomada unica por guardrail, preservando checkpoints'
    sleep 120
done
exit "$RC"
