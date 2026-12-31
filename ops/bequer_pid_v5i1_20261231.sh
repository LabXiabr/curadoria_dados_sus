#!/usr/bin/env bash
# V5I.1: independent per-host chains, recent-first, hard end-of-window.
set -Eeuo pipefail
umask 077
H=$(hostname -s)
SELF=$(readlink -f "$0")
SRC=$(dirname "$SELF")
PYFILE=suslabx_pid_v5i_referencia.py
DEP=suslabx_pid_v5f_nacional.py
DEP_SHA=0b050219323b3e48514df752b56946aa4dad2b868615bba0ccba11865e08db83
GDEP=suslabx_pid_v5g_persistencia.py
GDEP_SHA=ebd777f35ce113cc277cf1dfa62861313ce4023ad659e9b0165845fc59a099c7
ROOT="$HOME/Downloads/erlen_pid_v5i1"
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=2)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=2)
remaining(){ echo $(( (DEADLINE-$(date +%s))/60 )); }
valid_id(){ [[ "$1" =~ ^[0-9]{8}_[0-9]{6}$ ]]; }
verify_code(){ [[ "$1" =~ ^[0-9a-f]{64}$ ]]; printf '%s  %s\n%s  %s\n%s  %s\n' "$1" "$SRC/$PYFILE" "$DEP_SHA" "$SRC/$DEP" "$GDEP_SHA" "$SRC/$GDEP"|sha256sum -c -; }
stage_name(){ case "$1" in prepare|recent|source|adjacent) echo bureta;; iq|iq-recent|routes) echo pipeta;; *) return 2;; esac; }
queue_status(){
    python3 - "$D/queue_status.json" "$RUN" "$PARENT" "$1" "${2:-}" <<'PY'
import os,json,sys,datetime
p,run,parent,status,stage=sys.argv[1:]
x=dict(run_id=run,parent_run=parent,status=status,stage=stage,updated=datetime.datetime.now().astimezone().isoformat(),production_assignments=0,test_consumed=False)
t=p+'.tmp';open(t,'w').write(json.dumps(x,indent=2)+'\n');os.replace(t,p)
PY
}
case "${1:-}" in
worker)
    RUN=${2:?}; PARENT=${3:?}; MODE=${4:?}; PIN=${5:?}; DEADLINE=${6:?}
    [[ "$DEADLINE" =~ ^[0-9]+$ ]]
    valid_id "$RUN"; valid_id "$PARENT"; test "$H" = "$(stage_name "$MODE")"
    case "$MODE" in
        prepare) MEM=12GB; TH=4; RSS=20; MIN=45; PY="$HOME/.venvs/suslabx-identidade/bin/python"; RUNNER=();;
        recent) MEM=16GB; TH=4; RSS=24; MIN=720; PY="$HOME/.venvs/suslabx-identidade/bin/python"; RUNNER=();;
        source) MEM=16GB; TH=4; RSS=24; MIN=1260; PY="$HOME/.venvs/suslabx-identidade/bin/python"; RUNNER=();;
        adjacent) MEM=14GB; TH=4; RSS=24; MIN=240; PY="$HOME/.venvs/suslabx-identidade/bin/python"; RUNNER=();;
        iq|iq-recent|routes)
            MEM=12GB; TH=4; RSS=18; MIN=1260
            [[ "$MODE" != routes ]] || { MEM=12GB; MIN=240; }
            PY="$HOME/.venvs/erlen-v5b-distribuido/bin/python"
            CPUSET=$(python3 -c 'import os; print(",".join(map(str,sorted(os.sched_getaffinity(0))[:4])))')
            RUNNER=(nice -n 10 taskset -c "$CPUSET");;
    esac
    OUT="/var/tmp/erlen_v5i1_${H}_ferre"
    FILE="pid_v5i1_${H}_${RUN}_${MODE}"
    PACK="$HOME/${FILE}_resultados.tar.gz"; FIM="$HOME/${FILE}_FIM.txt"
    mkdir -p "$OUT"; chmod 700 "$OUT"
    finish(){
        local rc=$? erc=0
        trap - EXIT; set +e
        if test -x "$PY"; then "$PY" "$SRC/$PYFILE" pack --output "$OUT" --archive "$PACK" || erc=$?
        else erc=2; fi
        {
            echo "=== V5I $H $MODE ENCERRADA: executor=$rc exportacao=$erc ==="
            date -Iseconds
            cat "$OUT/status.json" 2>/dev/null || true
            ls -lh "$PACK" 2>/dev/null || true
        } | tee "$FIM.tmp"
        mv "$FIM.tmp" "$FIM"
        exit "$rc"
    }
    trap finish EXIT
    test -x "$PY"; verify_code "$PIN"
    cd "$HOME/pid_v5b_distribuido_exec"
    exec 9>.v5d_worker.lock
    echo "WAIT_SHARED_LOCK $H $MODE $(date -Iseconds)"
    flock -w 300 9
    echo "LOCK_ACQUIRED $(date -Iseconds)"
    if pgrep -af '[p]ython.*suslabx_pid_v5h_nacional.py (source|iq|audit)'; then echo PREVIOUS_EXECUTOR_ACTIVE; exit 75; fi
    LEFT=$(remaining)
    if ((LEFT<12)); then echo WINDOW_EXHAUSTED; exit 75; fi
    # Regression test once per deployed immutable code directory/host.
    if ! test -s "$SRC/SELFTEST_OK"; then
        T=$(mktemp -d "$SRC/selftest.XXXXXX")
        timeout 10m "$PY" -u "$SRC/$PYFILE" self-test --output "$T" --memory 1GB --threads 1
        echo "$PIN" >"$SRC/SELFTEST_OK"
    fi
    LEFT=$(remaining); ((LEFT>=12)) || exit 75
    ((MIN <= LEFT-8)) || MIN=$((LEFT-8))
    echo "ORCAMENTO $MODE $MIN min; janela termina $(date -d "@$DEADLINE" -Iseconds)"
    "${RUNNER[@]}" timeout --signal=INT --kill-after=120s "$((MIN+2))m"       "$PY" -u "$SRC/$PYFILE" "$MODE" --output "$OUT" --parent-run "$PARENT" --run-id "$RUN"       --budget-min "$MIN" --memory "$MEM" --threads "$TH" --max-rss-gib "$RSS"
    ;;
enqueue|start)
    test "$H" = bequer
    PARENT=${2:?V5H run id}; PIN=${3:?Python SHA256}; DEADLINE=${4:?epoch final}; [[ "$DEADLINE" =~ ^[0-9]+$ ]]; (( $(remaining) >= 15 )); valid_id "$PARENT"; verify_code "$PIN"
    mkdir -p "$ROOT"; exec 9>"$ROOT/.launch.lock"; flock -n 9
    if test -s "$ROOT/latest_run.txt"; then
        OLD=$(cat "$ROOT/latest_run.txt"); MP=$(cat "$ROOT/$OLD/queue.pid" 2>/dev/null || echo 0)
        if [[ "$MP" =~ ^[1-9][0-9]*$ ]] && ps -p "$MP" -o args= | grep -Fq "$OLD"; then
            echo "Fila anterior ativa: $OLD"; exit 2
        fi
    fi
    RUN=$(date +%Y%m%d_%H%M%S); D="$ROOT/$RUN"; mkdir -m700 "$D"
    echo "$RUN" >"$ROOT/latest_run.txt"; echo "$PARENT" >"$D/parent_run.txt"; echo "$PIN" >"$D/code.sha256"; echo "$DEADLINE" >"$D/deadline.txt"
    # A local queue process remains alive after terminal closure.
    nohup bash "$SELF" queue "$RUN" "$PARENT" "$PIN" "$DEADLINE" </dev/null >"$D/monitor.log" 2>&1 9>&- &
    MP=$!; echo "$MP" >"$D/queue.pid"; flock -u 9; exec 9>&-
    echo "RUN=$RUN parent=$PARENT monitor=$MP resultados=$D"
    echo 'Ctrl+C fecha apenas a visualização. A fila fica no bequer.'
    tail --pid="$MP" -n 40 -F "$D/monitor.log"
    ;;
queue)
    test "$H" = bequer
    RUN=${2:?}; PARENT=${3:?}; PIN=${4:?}; DEADLINE=${5:?}; [[ "$DEADLINE" =~ ^[0-9]+$ ]]; valid_id "$RUN"; valid_id "$PARENT"; verify_code "$PIN"
    D="$ROOT/$RUN"; test -d "$D"; exec 9>"$ROOT/.queue.lock"; flock -n 9
    STAGE=WAIT_V5H
    trap 'rc=$?; if ((rc)); then queue_status FAILED "$STAGE"; echo "=== V5I FILA INTERROMPIDA rc=$rc etapa=$STAGE ==="; fi' EXIT
    queue_status WAITING_PARENT "$STAGE"
    # Wait only for the exact V5H run and require both successful exports.
    waited=0
    while :; do
        ok=0
        for MH in bureta pipeta; do
            if x=$("${SSH[@]}" "$MH" "bash -s -- '$PARENT'" <<'EOF'
set -u
H=$(hostname -s); P=$1; O="/var/tmp/erlen_v5h_${H}_ferre"
F="$HOME/pid_v5h_${H}_${P}_FIM.txt"
if ! test -s "$F"; then echo WAIT; exit 0; fi
head -1 "$F"
if ! grep -q 'executor=0 exportacao=0' "$F"; then echo FAIL; exit 0; fi
python3 - "$O" "$P" "$H" <<'PY'
import json,sys,pathlib
o,p,h=sys.argv[1:];o=pathlib.Path(o)
try:
    s=json.loads((o/'status.json').read_text())
    ok=s['status']=='V5H_COMPLETE' and s['run_id']==p
    if h=='bureta':
        a=json.loads((o/'audit_status.json').read_text())
        ok=ok and a['status']=='AUDIT_COMPLETE' and a['completed']==a['planned']==s['months_done']==s['months_planned']
    else:ok=ok and s['stage']=='IQ_AND_WINDOWS_COMPLETE' and s['bundles_done']==s['bundles_ready'] and s['historical_done']==s['recent_done']==27
    print('PARENT_OK' if ok else 'FAIL')
except Exception:print('FAIL')
PY
EOF
); then
                echo "V5H $MH $(date -Iseconds) $x"
                if grep -qx FAIL <<<"$x"; then echo "V5H $MH sem conclusão verificável; retomar V5H antes da V5I"; exit 75; fi
                if grep -qx PARENT_OK <<<"$x"; then ok=$((ok+1)); fi
            else echo "SSH_WAIT $MH"; fi
        done
        ((ok!=2)) || break
        waited=$((waited+1)); if ((waited>480)); then echo 'V5H espera excedeu 24h'; exit 75; fi
        (( $(remaining) >= 15 )) || exit 75
        sleep 60
    done
    echo "=== PARENT_V5H_COMPLETE $PARENT ==="
    # One private code directory per queue; no package installations or updates.
    REM="pid_v5i1_exec_$RUN"
    for MH in bureta pipeta; do
        "${SSH[@]}" "$MH" "umask 077; mkdir -m700 \$HOME/$REM"
        "${SCP[@]}" "$SELF" "$SRC/$PYFILE" "$SRC/$DEP" "$SRC/$GDEP" "$MH:$REM/"
    done
    launch(){
        local mode=$1 host; host=$(stage_name "$mode")
        if (( $(remaining)<15 )); then echo "SKIP_WINDOW $mode"; return 75; fi
        local file="pid_v5i1_${host}_${RUN}_${mode}"
        "${SSH[@]}" "$host" "umask 077; nohup bash \$HOME/$REM/$(basename "$SELF") worker '$RUN' '$PARENT' '$mode' '$PIN' '$DEADLINE' </dev/null >\$HOME/$file.log 2>&1 & echo \$!" >"$D/$mode.pid"
        echo "LAUNCH $host $mode PID=$(cat "$D/$mode.pid")"
    }
    poll(){
        local mode=$1 host pid file x ok=0
        host=$(stage_name "$mode"); pid=$(cat "$D/$mode.pid")
        file="pid_v5i1_${host}_${RUN}_${mode}"
        if test -f "$D/$mode.ok"; then echo "$mode já coletado"; return 0; fi
        echo "====== $host $mode $(date -Iseconds) ======"
        if ! x=$("${SSH[@]}" "$host" "bash -s -- '$RUN' '$mode' '$pid'" <<'EOF'
set -u
H=$(hostname -s); RUN=$1; MODE=$2; PID=$3
OUT="/var/tmp/erlen_v5i1_${H}_ferre"; FILE="pid_v5i1_${H}_${RUN}_${MODE}"
cat "$OUT/status.json" 2>/dev/null || true
free -h | grep -E 'Mem|Swap'
df -h /var/tmp | tail -1
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -10 "$HOME/$FILE.log" 2>/dev/null || true
if test -s "$HOME/${FILE}_FIM.txt"; then echo __FINISHED__
elif [[ "$PID" =~ ^[0-9]+$ ]] && ps -p "$PID" -o args= | grep -Fq "$RUN"; then echo __ACTIVE__
else echo __NO_EXECUTOR__; fi
EOF
); then echo SSH_WAIT; return 1; fi
        echo "$x"
        if grep -qx __FINISHED__ <<<"$x"; then
            for ext in FIM.txt resultados.tar.gz; do
                if ! "${SCP[@]}" "$host:${file}_$ext" "$D/${file}_$ext.incoming"; then
                    echo "EXPORT_WAIT $host $mode $ext"
                    if [[ "$ext" == resultados.tar.gz ]] && test -s "$D/${file}_FIM.txt" && grep -Eq 'exportacao=[1-9][0-9]*' "$D/${file}_FIM.txt"; then touch "$D/$mode.failed"; return 2; fi
                    return 1
                fi
                if [[ "$ext" == resultados.tar.gz ]]; then tar -tzf "$D/${file}_$ext.incoming" >/dev/null || return 1; fi
                mv "$D/${file}_$ext.incoming" "$D/${file}_$ext"
            done
            "${SCP[@]}" "$host:$file.log" "$D/" || true
            if grep -q 'executor=0 exportacao=0' "$D/${file}_FIM.txt"; then
                touch "$D/$mode.ok"; printf '\a=== %s %s CONCLUÍDO / COLETADO ===\n' "$host" "$mode"; return 0
            else touch "$D/$mode.failed"; return 2; fi
        elif grep -qx __NO_EXECUTOR__ <<<"$x"; then
            if test -f "$D/$mode.missing"; then
                "${SCP[@]}" "$host:$file.log" "$D/" || true
                touch "$D/$mode.failed"; echo "EXECUTOR AUSENTE SEM FIM"; return 2
            fi
            touch "$D/$mode.missing"
        else rm -f "$D/$mode.missing"; fi
        return 1
    }
    marker_ok(){
        local mode=$1 mh marker
        mh=$(stage_name "$mode")
        case "$mode" in
            prepare) marker=I4_INPUT_DONE.json;;
            recent) marker=I1_RECENT_DONE.json;;
            adjacent) marker=I3_DONE.json;;
            source) marker=I1_DONE.json;;
            routes) marker=I4_DONE.json;;
            iq-recent) marker=I2_RECENT_DONE.json;;
            iq) marker=I2_DONE.json;;
        esac
        "${SSH[@]}" "$mh" "cat /var/tmp/erlen_v5i1_${mh}_ferre/$marker" | python3 -c 'import json,sys;x=json.load(sys.stdin);assert x["parent_run"]==sys.argv[1] and x["code"]==sys.argv[2]' "$PARENT" "$PIN"
    }
    # State machine. Each host advances immediately when its own prerequisite
    # finishes, regardless of the other host's speed. Independent prep failure
    # never blocks the full census.
    check_mode(){
        local m=$1 rc=0
        if test -f "$D/$m.failed"; then return 2; fi
        poll "$m" || rc=$?
        if ((rc==0)); then
            if marker_ok "$m"; then
                touch "$D/$m.verified"; return 0
            else
                echo "MARKER_INVALID $m"; touch "$D/$m.failed"; return 2
            fi
        fi
        return "$rc"
    }
    start_mode(){
        local m=$1
        if launch "$m"; then return 0; fi
        touch "$D/$m.failed"; echo "NOT_LAUNCHED $m"; return 1
    }
    STAGE=PREPARE
    queue_status RUNNING "$STAGE"
    prc=2
    if start_mode prepare; then
        while :; do
            prc=0; check_mode prepare || prc=$?
            ((prc==1)) || break
            if (( $(date +%s)>DEADLINE+1800 )); then echo "MONITOR_DEADLINE"; break; fi
            sleep 60
        done
    fi
    b=recent
    if ((prc==0)); then p=routes; else p=iq-recent; fi
    start_mode "$b" || b=done
    start_mode "$p" || p=done
    while [[ "$b" != done || "$p" != done ]]; do
        STAGE="bureta:$b pipeta:$p"
        queue_status RUNNING "$STAGE"
        if [[ "$b" != done ]]; then
            br=0; check_mode "$b" || br=$?
            if ((br!=1)); then
                case "$b" in
                    recent)
                        if ((br==0)); then b=adjacent
                        else b=done; fi;;
                    adjacent) b=source;; # adjacent is diagnostic; history remains useful on failure
                    source) b=done;;
                esac
                if [[ "$b" != done ]]; then start_mode "$b" || b=done; fi
            fi
        fi
        if [[ "$p" != done ]]; then
            pr=0; check_mode "$p" || pr=$?
            if ((pr!=1)); then
                case "$p" in
                    routes) p=iq-recent;;
                    iq-recent)
                        # Full national history depends on I1 recent; never
                        # wait indefinitely after a failed census.
                        if test -f "$D/recent.failed"; then p=done; else p=iq; fi;;
                    iq) p=done;;
                esac
                if [[ "$p" != done ]]; then start_mode "$p" || p=done; fi
            fi
        fi
        if [[ "$b" == done && "$p" == done ]]; then break; fi
        # If no more source can arrive, I2 receives an explicit end signal via
        # its own checked status; do not launch another stage after the deadline.
        if (( $(date +%s)>DEADLINE+1800 )); then echo "MONITOR_DEADLINE"; break; fi
        sleep 120
    done
    missing=()
    for m in prepare recent adjacent source routes iq-recent iq; do
        test -s "$D/$m.verified" || test -f "$D/$m.verified" || missing+=("$m")
    done
    if (("${#missing[@]}"==0)); then
        queue_status COMPLETE ALL_SEVEN
        printf '\a=== V5I.1 FILA COMPLETA: %s ===\n' "$D"
    else
        queue_status PARTIAL "${missing[*]}"
        printf '\a=== V5I.1 FILA PARCIAL: etapas restantes %s ===\n' "${missing[*]}"
    fi
    ls -lh "$D"/*tar.gz 2>/dev/null || true
    ;;
collect|status)
    test "$H" = bequer; RUN=${2:-$(cat "$ROOT/latest_run.txt")}; valid_id "$RUN"; D="$ROOT/$RUN"
    cat "$D/queue_status.json" 2>/dev/null || true
    for MH in bureta pipeta; do
        echo "==== $MH ===="
        "${SSH[@]}" "$MH" 'H=$(hostname -s); cat "/var/tmp/erlen_v5i1_${H}_ferre/status.json" 2>/dev/null || true; df -h /var/tmp | tail -1; free -h | grep -E "Mem|Swap"; sensors 2>/dev/null | grep -E "Tctl|Composite" || true' || true
    done
    echo "=== MONITOR ==="; tail -35 "$D/monitor.log" 2>/dev/null || true
    echo "=== RESULTADOS COLETADOS ==="; ls -lh "$D"/*tar.gz "$D"/*FIM.txt 2>/dev/null || true
    ;;
monitor)
    test "$H" = bequer; RUN=${2:-$(cat "$ROOT/latest_run.txt")}; valid_id "$RUN"; D="$ROOT/$RUN"
    MP=$(cat "$D/queue.pid")
    tail --pid="$MP" -n 40 -F "$D/monitor.log"
    ;;
*) echo "Uso: $0 enqueue V5H_RUN SHA256 DEADLINE_EPOCH | collect [RUN] | status [RUN] | monitor [RUN]"; exit 2;;
esac
