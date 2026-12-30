#!/usr/bin/env bash
# Fixed dependency queue, no autonomous code generation. Holds the same lock
# as V5D6. Never touches production or independent reserve.
set -Eeuo pipefail
umask 077
H=$(hostname -s)
RUN=${1:?queue run}; [[ "$RUN" =~ ^[0-9]{8}_[0-9]{6}$ ]] || exit 2
case "$H" in
    bureta) PY="$HOME/.venvs/suslabx-identidade/bin/python"; THREADS=6; MEM=18GB; RSS=24; MODE=shamam ;;
    pipeta) PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"; THREADS=2; MEM=8GB; RSS=18; MODE=legacy ;;
    *) exit 2 ;;
esac
D5=suslabx_pid_v5d5_ampliado.py
D6=suslabx_pid_v5d6_contraste.py
D7=suslabx_pid_v5d7_fila.py
PIN5=e97c7a1d6521f5c49ca7892f7528b9863cc26c808ee2e56e41413ad4618eb884
PIN6=cadc2a485637b4e4f96a712789d2dc2119b1a54e711483dcbc4f3179e79f2d7e
PIN7=0cab58395c1afcbed903f7957e1c94f2d8980768abca7376b13b0b3934dcc411
REF=f552a8c98077832e4ae7fce7964da2bce3fd231d
REF6=c9190950a3b73816501792ee0b4c672f0d2d3c80
DIR="$HOME/pid_v5b_distribuido_exec"
PARENT="/var/tmp/erlen_v5d5_${H}_ferre"
V6="/var/tmp/erlen_v5d6_${H}_ferre"
F6=/var/tmp/erlen_v5d6_fusion_ferre
CTX=/var/tmp/erlen_v5d6_context_ferre
V7="/var/tmp/erlen_v5d7_${H}_ferre"
F7=/var/tmp/erlen_v5d7_fusion_ferre
V8="/var/tmp/erlen_v5d8_${H}_ferre"
Q="$HOME/erlen_queue_$RUN"
mkdir -m700 "$Q"
STOP="$Q/STOP_BEFORE_NEXT"
FIM="$HOME/erlen_queue_${H}_${RUN}_FIM.txt"
RLOG="$Q/stages.tsv"
printf 'time\tstage\tstate\trc\tarchive\n' > "$RLOG"
START=$SECONDS; TOTAL=2160; STAGE=WAIT_V6; FAILED=0; RUNNER=()
remaining() { echo "$((TOTAL-(SECONDS-START)/60))"; }
write_status() {
    local state="$1"; shift
    python3 - "$Q/status.json" "$state" "$STAGE" "$RUN" "$(remaining)" "$*" <<'PY'
import json,sys,os
from pathlib import Path
from datetime import datetime
p=Path(sys.argv[1]);q=p.with_suffix('.tmp')
q.write_text(json.dumps(dict(status=sys.argv[2],stage=sys.argv[3],run=sys.argv[4],remaining_minutes=int(sys.argv[5]),
    detail=sys.argv[6],updated=datetime.now().astimezone().isoformat(),production_assignments=0,test_consumed=False),indent=2))
os.replace(q,p)
PY
}
finish() {
    local rc=$?
    trap - EXIT
    set +e
    if [[ -e "$STOP" || "$rc" == 76 ]]; then state=QUEUE_PAUSED
    elif (( rc != 0 || FAILED )); then state=QUEUE_ENDED_WITH_PENDING
    else state=QUEUE_COMPLETE
    fi
    write_status "$state" "executor=$rc; inspect stages.tsv"
    {
        echo "=== $state $H $(date -Iseconds) ==="
        cat "$Q/status.json"
        cat "$RLOG"
        ls -lh "$HOME"/erlen_queue_"${H}"_"${RUN}"_*.tar.gz 2>/dev/null || true
    } | tee "$FIM.tmp"
    mv "$FIM.tmp" "$FIM"
    exit "$rc"
}
trap finish EXIT
state() {
    python3 - "$1/status.json" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
print(json.loads(p.read_text()).get('status','MISSING') if p.is_file() else 'MISSING')
PY
}
record() {
    printf '%s\t%s\t%s\t%s\t%s\n' "$(date -Iseconds)" "$1" "$2" "$3" "${4:-}" | tee -a "$RLOG"
}
check_next() {
    test ! -e "$STOP" || { echo 'STOP_BEFORE_NEXT: finalizacao da fila, checkpoint preservado'; exit 76; }
    (( $(remaining) > 20 )) || exit 75
}
get_code() {
    local name="$1" pin="$2" ref="$3"
    if test -f "$name" && printf '%s  %s\n' "$pin" "$name" | sha256sum -c -; then return 0; fi
    curl -fsSL --retry 3 --connect-timeout 20 "https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$ref/ops/$name" -o "$name.download"
    printf '%s  %s\n' "$pin" "$name.download" | sha256sum -c -
    mv "$name.download" "$name"
}
cd "$DIR"; test -x "$PY"
exec 9>.v5d_worker.lock
# Wait on the same mutex as original V6, writing heartbeat every 30 min.
write_status WAITING "V5D6 lock"
until flock -w 1800 9; do
    check_next
    write_status WAITING 'previous worker still holds lock'
    echo "WAIT_PREVIOUS $(date -Iseconds)"
done
check_next
STAGE=CHECK_CODE; write_status RUNNING
printf '%s  %s\n' "$PIN5" "$D5" | sha256sum -c -
get_code "$D6" "$PIN6" "$REF6"
get_code "$D7" "$PIN7" "$REF"
"$PY" -m py_compile "$D7"
if [[ "$H" == pipeta ]]; then
    CPUSET=$("$PY" -c 'import os;print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')
    RUNNER=(nice -n 10 taskset -c "$CPUSET")
fi
"${RUNNER[@]}" timeout 15m "$PY" -u "$D7" self-test --output "$Q/selftest" --ml-threads "$THREADS"
wait_resource() {
    local i j ok
    for i in {1..30}; do
        check_next
        j=$("$PY" -u suslabx_pid_v5d2_open_set.py resources) || return 1
        echo "RESOURCE $j"
        ok=$("$PY" -c 'import json,sys; j=json.loads(sys.argv[1]); c=j["cpu_c"]; print(int(j["ready"] and (c is None or c<(73 if j["host"]=="pipeta" else 78))))' "$j")
        [[ "$ok" == 1 ]] && return 0
        write_status WAITING 'resources / thermal guard'
        sleep 60
    done
    return 75
}
archive() {
    local stage="$1" code="$2" out="$3"
    local pack="$HOME/erlen_queue_${H}_${RUN}_${stage}.tar.gz"
    if test -s "$out/status.json"; then
        "$PY" -u "$code" pack --output "$out" --archive "$pack" || return 1
        printf '%s\n' "$pack"
    else
        return 1
    fi
}
runstage() {
    local stage="$1" code="$2" mode="$3" out="$4" expect="$5" cap="$6"
    shift 6
    STAGE="$stage"; check_next
    local st rc=0 mins pack=""
    st=$(state "$out")
    if [[ "$st" == "$expect" ]]; then
        pack=$(archive "$stage" "$code" "$out" | tail -1) || { FAILED=1; record "$stage" EXPORT_FAILED 1; return 0; }
        record "$stage" REUSED 0 "$pack"; return 0
    fi
    # Never retry a code failure automatically. A timeout/aborted run has
    # a single preauthorized resume per stage with exactly the pinned inputs.
    if [[ "$st" == *_FAILED ]]; then
        record "$stage" SKIP_PRIOR_ERROR 1; FAILED=1; return 0
    fi
    wait_resource || { record "$stage" RESOURCES_PENDING 75; FAILED=1; return 0; }
    mins=$(( $(remaining)-10 )); (( mins<=cap )) || mins="$cap"
    check_next; write_status RUNNING "$stage $mins min"
    "${RUNNER[@]}" timeout --signal=INT --kill-after=120s "$((mins+2))m" \
       "$PY" -u "$code" "$mode" --output "$out" --budget-min "$mins" --memory "$MEM" \
       --ml-threads "$THREADS" --max-rss-gib "$RSS" --min-free-gib 5 "$@" || rc=$?
    st=$(state "$out"); pack=$(archive "$stage" "$code" "$out" | tail -1) || { pack=""; FAILED=1; }
    record "$stage" "$st" "$rc" "$pack"
    if [[ "$st" != "$expect" || "$rc" != 0 ]]; then FAILED=1; fi
}
# Only resume V5D5 if previous worker left a non-failed partial run.
if [[ $(state "$PARENT") != V5D5_COMPLETE ]]; then
    if [[ "$H" == bureta ]]; then
        runstage V5D5_RESUME "$D5" shamam "$PARENT" V5D5_COMPLETE 180 --shard 6000
    fi
fi
if [[ $(state "$PARENT") != V5D5_COMPLETE ]]; then
    STAGE=DEPENDENCY_MISSING; record "$STAGE" V5D5_NOT_COMPLETE 75; exit 75
fi
# Local V6 resumes, if it was interrupted, otherwise only export.
runstage V6_LOCAL "$D6" "$MODE" "$V6" V5D6_COMPLETE 240 --parent "$PARENT"
if [[ $(state "$V6") == V5D6_COMPLETE ]]; then
    runstage V7_LOCAL "$D7" v7 "$V7" V5D7_COMPLETE 240 --mode "$MODE" --parent "$PARENT" --v6 "$V6"
else
    record V7_LOCAL SKIP_V6_NOT_COMPLETE 75; FAILED=1
fi
if [[ "$H" == bureta ]]; then
    STAGE=PEER_CONTEXT; check_next
    if ! test -s "$CTX/manifest.json"; then
        PEER=ferre@192.168.88.11
        TMP="${CTX}.incoming.${RUN}.$$"
        mkdir -m700 "$TMP"
        if scp -o BatchMode=yes -o ConnectTimeout=15 "$PEER:$CTX/manifest.json" "$PEER:$CTX/GATE.npz" "$PEER:$CTX/CAL.npz" "$TMP/"; then
            chmod 600 "$TMP"/*
            test ! -e "$CTX" && mv "$TMP" "$CTX"
        fi
    fi
    if test -s "$CTX/manifest.json"; then
        runstage V6_FUSION "$D6" fusion "$F6" V5D6_COMPLETE 240 --parent "$PARENT" --peer "$CTX"
        if [[ $(state "$F6") == V5D6_COMPLETE ]]; then
            runstage V7_FUSION "$D7" v7 "$F7" V5D7_COMPLETE 240 --mode fusion --parent "$PARENT" --v6 "$F6" --peer "$CTX"
        else
            record V7_FUSION SKIP_V6_FUSION_NOT_COMPLETE 75; FAILED=1
        fi
    else
        record V7_FUSION SKIP_CONTEXT_MISSING 75; FAILED=1
    fi
fi
# Independent of V6/V7 metrics; no pair generation; different learners
# on each host. Never redo a completed stage.
runstage V8_RERANK "$D7" v8 "$V8" V5D8_COMPLETE 480 --mode "$MODE" --parent "$PARENT"
STAGE=END
