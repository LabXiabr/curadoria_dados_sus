#!/usr/bin/env bash
# Launch on each host; bequer launches both via SSH. No PostgreSQL or reserve.
set -Eeuo pipefail
umask 077
H=$(hostname -s)
RUN=${1:?run stamp}
[[ "$RUN" =~ ^[0-9]{8}_[0-9]{6}$ ]] || exit 2
DIR="$HOME/pid_v5b_distribuido_exec"
D5=suslabx_pid_v5d5_ampliado.py
D6=suslabx_pid_v5d6_contraste.py
REF=c9190950a3b73816501792ee0b4c672f0d2d3c80
PIN=cadc2a485637b4e4f96a712789d2dc2119b1a54e711483dcbc4f3179e79f2d7e
PIN5=e97c7a1d6521f5c49ca7892f7528b9863cc26c808ee2e56e41413ad4618eb884
PARENT="/var/tmp/erlen_v5d5_${H}_ferre"
OUT="/var/tmp/erlen_v5d6_${H}_ferre"
FUSION=/var/tmp/erlen_v5d6_fusion_ferre
CTX=/var/tmp/erlen_v5d6_context_ferre
END="$HOME/pid_v5d6_${H}_${RUN}_FIM.txt"
PACK="$HOME/pid_v5d6_${H}_${RUN}_resultados.tar.gz"
FPACK="$HOME/pid_v5d6_fusion_${RUN}_resultados.tar.gz"
D5PACK="$HOME/pid_v5d5_${H}_resultados_20261228.tar.gz"
START=$SECONDS; TOTAL=600
LOCKED=0; STAGE=INIT
case "$H" in
    bureta) PY="$HOME/.venvs/suslabx-identidade/bin/python"; MODE=shamam; THREADS=6; MEM=18GB; RSS=24 ;;
    pipeta) PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; MODE=legacy; THREADS=2; MEM=8GB; RSS=18 ;;
    *) exit 2 ;;
esac
D6READY=0
D5READY=0
RUNNER=()
finish() {
    local rc=$? p1=1 p2=0 p5=1
    trap - EXIT
    set +e
    if (( LOCKED )); then
        if (( D5READY )) && test -s "$PARENT/status.json"; then
            "$PY" -u "$D5" pack --output "$PARENT" --archive "$D5PACK"; p5=$?
        fi
        if (( D6READY )) && test -s "$OUT/status.json"; then
            "$PY" -u "$D6" pack --output "$OUT" --archive "$PACK"; p1=$?
        fi
        if [[ "$H" == bureta ]] && (( D6READY )) && test -s "$FUSION/status.json"; then
            "$PY" -u "$D6" pack --output "$FUSION" --archive "$FPACK"; p2=$?
        fi
    fi
    {
        echo "=== V5D.6 $H ENCERRADA: executor=$rc exportacao=$p1 fusion_exportacao=$p2 v5d5_exportacao=$p5 stage=$STAGE ==="
        date -Iseconds
        for D in "$PARENT" "$OUT" "$FUSION"; do
            if test -s "$D/status.json"; then echo "=== $D ==="; cat "$D/status.json"; fi
        done
        for P in "$D5PACK" "$PACK" "$FPACK"; do test ! -s "$P" || ls -lh "$P"; done
        echo '=== FIM ==='
    } | tee "$END.tmp"
    mv -f "$END.tmp" "$END"
    if (( rc == 0 && (p1 != 0 || p2 != 0 || p5 != 0) )); then rc=1; fi
    exit "$rc"
}
cd "$DIR"
test -x "$PY"
trap finish EXIT
echo "=== V5D.6 $H $MODE ==="; date -Iseconds
exec 9>.v5d_worker.lock
STAGE=WAIT_PREVIOUS
while ! flock -w 60 9; do
    echo "WAIT_PREVIOUS_EXECUTOR $(date -Iseconds)"
    (( SECONDS-START < 180*60 )) || exit 75
done
LOCKED=1
STAGE=CHECK_CODE
printf '%s  %s\n' "$PIN5" "$D5" | sha256sum -c -
D5READY=1
if ! { test -f "$D6" && printf '%s  %s\n' "$PIN" "$D6" | sha256sum -c -; }; then
    curl -fsSL --retry 3 --connect-timeout 20 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops/$D6" -o "$D6.download"
    printf '%s  %s\n' "$PIN" "$D6.download" | sha256sum -c -
    mv -f "$D6.download" "$D6"
fi
D6READY=1
"$PY" -m py_compile "$D6"
if [[ "$H" == pipeta ]]; then
    CPUSET=$("$PY" -c 'import os;print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')
    RUNNER=(nice -n 10 taskset -c "$CPUSET")
fi
STAGE=SELFTEST
"${RUNNER[@]}" timeout 15m "$PY" -u "$D6" self-test --output "$OUT" --ml-threads "$THREADS"
state() {
    "$PY" -c 'import json,sys; from pathlib import Path; p=Path(sys.argv[1]); print(json.loads(p.read_text()).get("status","MISSING") if p.is_file() else "MISSING")' "$1/status.json"
}
remaining() { echo "$(( TOTAL-(SECONDS-START)/60 ))"; }
wait_resource() {
    # Use current thermal/available memory; do not disable system safeguards.
    local limit=0 j ok
    while :; do
        j=$("$PY" -u suslabx_pid_v5d2_open_set.py resources) || return 1
        echo "RESOURCE $j"
        ok=$("$PY" -c 'import json,sys; j=json.loads(sys.argv[1]); c=j["cpu_c"]; print(int(j["ready"] and (c is None or c<(73 if j["host"]=="pipeta" else 78))))' "$j")
        [[ "$ok" == 1 ]] && return 0
        (( $(remaining) > 15 && limit < 30 )) || return 75
        sleep 60; limit=$((limit+1))
    done
}
# Resume precisely the original V5D5 6,000-person shard plan. 14k were
# incomplete in supplied log. Do not reset/retrain/reblock completed shards.
if [[ $(state "$PARENT") != V5D5_COMPLETE ]]; then
    [[ "$H" == bureta ]] || { echo "Pipeta V5D5 parent incomplete"; exit 1; }
    STAGE=V5D5_RESUME
    for ATT in 1 2 3; do
        R=$(remaining); (( R > 40 )) || exit 75
        wait_resource
        M=$((R-10)); (( M <= 180 )) || M=180
        echo "=== V5D5 RETOMADA $ATT – $M minutos ==="
        RC=0
        timeout --signal=INT --kill-after=120s "$((M+2))m" "$PY" -u "$D5" shamam \
            --output "$PARENT" --budget-min "$M" --memory 18GB --ml-threads 6 \
            --max-rss-gib 24 --min-free-gib 5 --shard 6000 || RC=$?
        "$PY" -u "$D5" pack --output "$PARENT" --archive "$D5PACK"
        if [[ $(state "$PARENT") == V5D5_COMPLETE ]]; then break; fi
        (( RC==75 || RC==124 || RC==137 || RC==130 )) || { (( RC != 0 )) || RC=1; exit "$RC"; }
        echo "RETRY_V5D5 rc=$RC"; sleep 120
    done
fi
[[ $(state "$PARENT") == V5D5_COMPLETE ]] || { echo 'V5D5 ainda incompleta: sem V5D6 nessa maquina'; exit 75; }
"$PY" -u "$D5" pack --output "$PARENT" --archive "$D5PACK"
echo "=== V5D5 COMPLETE (parent preserved) ==="
cat "$PARENT/status.json"
# Bounded worker, retains all complete folds and checkpoints.
worker() {
    local mode="$1" dest="$2" cap="$3" reserve="$4" rc r m
    shift 4
    for i in 1 2 3; do
        r=$(remaining); m=$((r-reserve))
        (( m>10 )) || return 75
        (( m<=cap )) || m="$cap"
        wait_resource || return $?
        echo "=== $mode attempt=$i budget=$m min ==="
        rc=0
        "${RUNNER[@]}" timeout --signal=INT --kill-after=120s "$((m+2))m" \
            "$PY" -u "$D6" "$mode" --output "$dest" --parent "$PARENT" --budget-min "$m" \
            --memory "$MEM" --ml-threads "$THREADS" --max-rss-gib "$RSS" --min-free-gib 5 "$@" || rc=$?
        (( rc!=0 )) || return 0
        (( rc==75 || rc==124 || rc==137 || rc==130 )) || return "$rc"
        echo "CHECKPOINT_RETRY mode=$mode rc=$rc"; sleep 120
    done
    return 75
}
if [[ "$H" == pipeta ]]; then
    STAGE=LEGACY_CONTEXT
    if ! test -s "$CTX/manifest.json"; then
        worker context "$OUT" 60 15 --context "$CTX"
    else
        echo "REUSE_CONTEXT $CTX"
    fi
    STAGE=LEGACY
    if [[ $(state "$OUT") != V5D6_COMPLETE ]]; then
        worker legacy "$OUT" 520 10
    fi
    STAGE=COMPLETE
else
    # Complete bounded local SHAMAM ablations, then compare independently
    # with the LEGACY target-confidence context (NOT candidate-ID agreement).
    STAGE=SHAMAM
    if [[ $(state "$OUT") != V5D6_COMPLETE ]]; then
        RC=0; worker shamam "$OUT" 220 90 || RC=$?
        "$PY" -u "$D6" pack --output "$OUT" --archive "$PACK"
        if (( RC != 0 && RC != 75 )); then exit "$RC"; fi
    fi
    STAGE=PEER_CONTEXT
    PEER=ferre@192.168.88.11
    if ! test -s "$CTX/manifest.json"; then
        for ATT in {1..15}; do
            if ssh -o BatchMode=yes -o ConnectTimeout=10 "$PEER" "test -s '$CTX/manifest.json'"; then
                TMP="${CTX}.incoming.${RUN}.$$.$ATT"
                mkdir -m700 "$TMP"
                if scp -o BatchMode=yes -o ConnectTimeout=15 "$PEER:$CTX/manifest.json" "$PEER:$CTX/GATE.npz" "$PEER:$CTX/CAL.npz" "$TMP/"; then
                    chmod 600 "$TMP"/*
                    test ! -e "$CTX"
                    mv "$TMP" "$CTX"
                    break
                fi
                # Do not delete a potentially valuable partial transfer.
                echo "PEER_COPY_FAILED $TMP"
            fi
            (( $(remaining)>25 )) || break
            echo "WAIT_PEER_CONTEXT attempt=$ATT"; sleep 60
        done
    fi
    if test -s "$CTX/manifest.json"; then
        STAGE=FUSION
        if [[ $(state "$FUSION") != V5D6_COMPLETE ]]; then
            worker fusion "$FUSION" 420 10 --peer "$CTX"
        fi
    else
        echo "PEER_CONTEXT_UNAVAILABLE; local SHAMAM retained"
        exit 75
    fi
    [[ $(state "$OUT") == V5D6_COMPLETE ]] || exit 75
    STAGE=COMPLETE
fi
