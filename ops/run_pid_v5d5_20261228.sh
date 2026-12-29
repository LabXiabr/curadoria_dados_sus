#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
HOST="$(hostname -s)"
DIR="$HOME/pid_v5b_distribuido_exec"
ARQ=suslabx_pid_v5d5_ampliado.py
REF=4660acd0910f86f86b41e70772837edaeba943d5
EXPORT=/var/tmp/erlen_v5d5_sp_export_ferre
OUT="/var/tmp/erlen_v5d5_${HOST}_ferre"
PEER=ferre@192.168.88.11
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
if [[ "$HOST" == bureta ]]; then
    PY="$HOME/.venvs/suslabx-identidade/bin/python"; MODE=shamam; TOTAL=540; THREADS=6; MEM=18GB; RSS=24
elif [[ "$HOST" == pipeta ]]; then
    PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; MODE=legacy; TOTAL=480; THREADS=2; MEM=8GB; RSS=18
else
    echo 'Host invalido'; exit 2
fi
PACK="$HOME/pid_v5d5_${HOST}_resultados_20261228.tar.gz"
END="$HOME/pid_v5d5_${HOST}_FIM_20261228.txt"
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
        echo "=== V5D.5 $HOST ENCERRADA: executor=$rc exportacao=$prc ==="
        date -Iseconds
        test ! -s "$OUT/status.json" || cat "$OUT/status.json"
        test ! -s "$PACK" || ls -lh "$PACK"
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv "$END.tmp" "$END"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5D.5 %s ENCERRADA (%s): %s ===\n' "$HOST" "$rc" "$END" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    (( rc != 0 || prc == 0 )) || rc="$prc"
    exit "$rc"
}
trap finish EXIT
rm -f "$END"
echo "=== V5D.5 SP $HOST $MODE ==="
date -Iseconds
fetch() {
    local name="$1" hash="$2"
    if [[ -f "$name" ]] && printf '%s  %s\n' "$hash" "$name" | sha256sum -c -; then return; fi
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$name" -o "$name.download"
    printf '%s  %s\n' "$hash" "$name.download" | sha256sum -c -
    mv "$name.download" "$name"
}
fetch suslabx_pid_v5d2_open_set.py cdc302930b8f19118edd799a11f82398adf693019cfe69c3def60919eb1e01e7
fetch suslabx_pid_v5d4_veto.py 4127ad0ba72e52b82debc549f1b8401a2e3e485c9470d01c55abdf7e1fddfedf
fetch "$ARQ" e97c7a1d6521f5c49ca7892f7528b9863cc26c808ee2e56e41413ad4618eb884
"$PY" -m py_compile "$ARQ"
RUN=()
if [[ "$HOST" == pipeta ]]; then
    CPUSET=$("$PY" -c 'import os;print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')
    RUN=(nice -n 10 taskset -c "$CPUSET")
fi
"${RUN[@]}" "$PY" -u "$ARQ" self-test --output "$OUT" --ml-threads "$THREADS"
transfer() {
    local expected localtemp remotehash
    expected=$(sha256sum "$EXPORT/bundle.json" | cut -d ' ' -f1) || return 1
    remotehash=$("${SSH[@]}" "$PEER" "if test -s '$EXPORT/bundle.json'; then sha256sum '$EXPORT/bundle.json' | cut -d ' ' -f1; fi") || return 1
    if [[ "$remotehash" != "$expected" ]]; then
        "${SSH[@]}" "$PEER" "test ! -e '$EXPORT'" || { echo 'Bundle remoto diferente: nao sobrescrever'; return 1; }
        localtemp="${EXPORT}.incoming.$(date +%s).$$"
        scp -o BatchMode=yes -o ConnectTimeout=10 -rp "$EXPORT" "$PEER:$localtemp" || return 1
        "${SSH[@]}" "$PEER" "test ! -e '$EXPORT' && mv '$localtemp' '$EXPORT'" || return 1
    fi
    scp -o BatchMode=yes -o ConnectTimeout=10 -p "$HOME/run_pid_v5d5_20261228.sh" "$PEER:run_pid_v5d5_20261228.sh" || return 1
    "${SSH[@]}" "$PEER" 'umask 077; nohup bash ~/run_pid_v5d5_20261228.sh </dev/null > ~/pid_v5d5_pipeta_20261228.log 2>&1 & echo "PIPETA PID: $!"' || return 1
}
if [[ "$HOST" == bureta ]]; then
    echo '=== EXPORTACAO NUMERICA PARA PIPETA ==='
    if timeout --signal=INT --kill-after=90s 60m "$PY" -u "$ARQ" export --output /var/tmp/erlen_v5d5_export_status_ferre --budget-min 55 --memory 8GB --ml-threads 2; then
        if transfer; then echo 'PIPETA_DISPATCH_OK'; else echo 'PIPETA_DISPATCH_FAILED: bureta continua'; fi
    else
        echo 'EXPORT_FAILED: bureta continua com SHAMAM local'
    fi
fi
DEADLINE=$((SECONDS+TOTAL*60)); ATTEMPT=0; RC=75
while (( SECONDS+300 < DEADLINE )); do
    if [[ "$HOST" == pipeta ]]; then
        J=$("$PY" -u suslabx_pid_v5d2_open_set.py resources)
        echo "RESOURCE $J"
        READY=$("$PY" -c 'import json,sys;j=json.loads(sys.argv[1]);print(int(j["ready"] and j["cpu_c"] is not None and j["cpu_c"]<73))' "$J")
        if [[ "$READY" != 1 ]]; then sleep 60; continue; fi
    fi
    R=$(((DEADLINE-SECONDS)/60))
    echo "=== $HOST $MODE: $R minutos restantes ==="
    if "${RUN[@]}" timeout --signal=INT --kill-after=120s "${R}m" "$PY" -u "$ARQ" "$MODE" --output "$OUT" \
        --budget-min "$R" --memory "$MEM" --ml-threads "$THREADS" --max-rss-gib "$RSS" --min-free-gib 5 --shard 6000; then
        RC=0; break
    else
        RC=$?
    fi
    if (( RC != 75 || ATTEMPT >= 2 )); then break; fi
    ATTEMPT=$((ATTEMPT+1)); echo 'Retomada com checkpoint'; sleep 180
done
exit "$RC"
