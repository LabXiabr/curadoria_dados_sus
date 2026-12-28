#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = pipeta
DIR="$HOME/pid_v5b_distribuido_exec"
PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"
ARQ=suslabx_pid_v5d4_veto.py
REF=f9ee25cb5f43da0dd94fd41a828041ebcdcfe513
HASH=4127ad0ba72e52b82debc549f1b8401a2e3e485c9470d01c55abdf7e1fddfedf
OUT=/var/tmp/erlen_v5d4_pipeta_ferre
PACK="$HOME/pid_v5d4_pipeta_resultados_20261228.tar.gz"
END="$HOME/pid_v5d4_pipeta_FIM_20261228.txt"
cd "$DIR"
test -x "$PY"
exec 9>.v5d_worker.lock
flock -n 9 || { echo 'Executor anterior ativo'; exit 2; }
finish() {
    local rc=$? prc=1
    trap - EXIT
    set +e
    if test -s "$OUT/status.json" && test -s "$ARQ"; then
        "$PY" -u "$ARQ" pack --output "$OUT" --archive "$PACK"; prc=$?
    fi
    {
        echo "=== V5D.4 PIPETA ENCERRADA: executor=$rc exportacao=$prc ==="
        date -Iseconds
        test ! -s "$OUT/status.json" || cat "$OUT/status.json"
        test ! -s "$PACK" || ls -lh "$PACK"
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv "$END.tmp" "$END"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5D.4 PIPETA ENCERRADA (%s). Consulte %s ===\n' "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    (( rc != 0 || prc == 0 )) || rc="$prc"
    exit "$rc"
}
trap finish EXIT
rm -f "$END"
echo '=== V5D.4 GO — VETO OPEN-SET DEV ==='
date -Iseconds
curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$ARQ" -o "$ARQ.download"
printf '%s  %s\n' "$HASH" "$ARQ.download" | sha256sum -c -
mv "$ARQ.download" "$ARQ"
"$PY" -m py_compile "$ARQ"
CPUSET=$("$PY" -c 'import os; print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')
nice -n 10 taskset -c "$CPUSET" "$PY" -u "$ARQ" self-test --ml-threads 2
DEADLINE=$((SECONDS+360*60))
ATTEMPT=0
RC=75
while (( SECONDS+300 < DEADLINE )); do
    J=$("$PY" -u suslabx_pid_v5d2_open_set.py resources)
    echo "RESOURCE $J"
    READY=$("$PY" -c 'import json,sys;j=json.loads(sys.argv[1]);print(int(j["ready"] and j["cpu_c"] is not None and j["cpu_c"]<73))' "$J")
    if [[ "$READY" != 1 ]]; then
        echo 'Aguarda temperatura/recursos 60s'
        sleep 60; continue
    fi
    R=$(((DEADLINE-SECONDS)/60))
    echo "=== V5D.4 $R minutos restantes; CPUs $CPUSET ==="
    if nice -n 10 taskset -c "$CPUSET" timeout --signal=INT --kill-after=90s "${R}m" \
        "$PY" -u "$ARQ" worker --output "$OUT" --budget-min "$R" --ml-threads 2 \
            --memory 8GB --min-free-gib 6 --max-rss-gib 18; then
        RC=0; break
    else
        RC=$?
    fi
    if (( RC != 75 || ATTEMPT >= 2 )); then break; fi
    ATTEMPT=$((ATTEMPT+1))
    echo 'Retomada por guardrail, preservando checkpoints'
    sleep 180
done
exit "$RC"
