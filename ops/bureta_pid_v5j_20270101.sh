#!/usr/bin/env bash
# Independent, private staging; never publish or update PostgreSQL.
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = bureta
SELF=$(readlink -f "$0")
DIR=$(dirname "$SELF")
CODE="$DIR/suslabx_pid_v5j_staging.py"
PIN=07bced478a8c32d8b2292af24c9f935d50eda6ee3decf53c1340084ab340c75b
RUN=20270101_v5j
BASE=/dados/abertos/suslabx/staging/erlen_pid
OUT="$BASE/$RUN"
LOG="$HOME/pid_v5j_20270101.log"
PACK="$HOME/pid_v5j_20270101_resultados.tar.gz"
PIP="/var/tmp/erlen_v5j_pipeta_ferre"
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=3)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=20 -o ServerAliveCountMax=3)
status(){
    echo "=== CANDIDATA $OUT ==="
    for f in "$OUT"/*status.json "$OUT"/STAGING_REVIEW.json; do
        if test -f "$f"; then echo "--- $(basename "$f")"; cat "$f"; fi
    done
    echo "=== PIPE TA QC ==="
    "${SSH[@]}" pipeta "cat '$PIP/qc_status.json' 2>/dev/null || true" || true
    echo "=== LOG ==="; tail -25 "$LOG" 2>/dev/null || true
    ls -lh "$PACK" 2>/dev/null || true
}
case "${1:-}" in
start)
    DEADLINE=${2:-$(date -d '2027-01-02 08:00:00 -0300' +%s)}
    [[ "$DEADLINE" =~ ^[0-9]+$ ]] && ((DEADLINE>$(date +%s)+900))
    mkdir -p -m700 "$OUT"; chmod 700 "$OUT"
    exec 9>"$OUT/.launch.lock"; flock -n 9
    if test -s "$OUT/worker.pid"; then
        p=$(cat "$OUT/worker.pid")
        if [[ "$p" =~ ^[1-9][0-9]*$ ]] && ps -p "$p" -o args= | grep -Fq "$SELF run"; then echo "V5J já ativa PID $p"; exit 0; fi
    fi
    echo "$PIN  $CODE" | sha256sum -c -
    python3 "$CODE" self-test
    nohup bash "$SELF" run "$DEADLINE" </dev/null >>"$LOG" 2>&1 9>&- &
    p=$!; echo "$p" >"$OUT/worker.pid"
    echo "PID=$p; prazo=$(date -d "@$DEADLINE" -Iseconds); staging=$OUT"
    echo 'Ctrl+C fecha somente a visualização.'
    flock -u 9; exec 9>&-
    tail --pid="$p" -n 20 -F "$LOG"
    ;;
run)
    DEADLINE=${2:?}; [[ "$DEADLINE" =~ ^[0-9]+$ ]]
    mkdir -p -m700 "$OUT"; chmod 700 "$OUT"
    exec 8>"$OUT/.run.lock"; flock -n 8
    echo "=== V5J START $(date -Iseconds) ==="
    findmnt -T "$OUT"; df -h "$OUT"
    echo "$PIN  $CODE" | sha256sum -c -
    py(){ python3 "$CODE" "$@" --run-id "$RUN" --output "$OUT" --deadline "$DEADLINE"; }
    finish(){
        local rc=$?
        trap - EXIT; set +e
        py review
        py pack --archive "$PACK"
        printf '\a=== V5J ENCERRADA rc=%s %s ===\n' "$rc" "$(date -Iseconds)"
        ls -lh "$PACK"
    }
    trap finish EXIT
    py plan
    # Stage data to the HDD, never consume the V5I working NVMe space.
    nice -n 15 ionice -c3 python3 "$CODE" stage --run-id "$RUN" --output "$OUT" --deadline "$DEADLINE" >"$OUT/stage.log" 2>&1 &
    ST=$!
    # PostgreSQL read-only using the two exact libpq services from the snapshot.
    nice -n 15 python3 "$CODE" pg --retry-unverified --run-id "$RUN" --output "$OUT" --deadline "$DEADLINE" >"$OUT/pg.log" 2>&1 &
    PG=$!
    # QC for ORIGINAL APAC: use the existing Pipeta Python environment.
    (
        set -e
        "${SSH[@]}" pipeta "umask 077; mkdir -p -m700 '$PIP'; chmod 700 '$PIP'; test -x \$HOME/.venvs/erlen-v5b-distribuido/bin/python; df -h /var/tmp"
        "${SCP[@]}" "$CODE" "pipeta:$PIP/suslabx_pid_v5j_staging.py"
        "${SSH[@]}" pipeta "set -e; echo '$PIN  $PIP/suslabx_pid_v5j_staging.py' | sha256sum -c -; exec nice -n 15 ionice -c3 \$HOME/.venvs/erlen-v5b-distribuido/bin/python -u '$PIP/suslabx_pid_v5j_staging.py' qc --run-id '$RUN' --output '$PIP' --deadline '$DEADLINE'"
        # Only the selected QC fields are transferred, using a private stage path.
        "${SCP[@]}" -r "pipeta:$PIP/quality_v5i1" "$OUT/"
        "${SCP[@]}" "pipeta:$PIP/qc_status.json" "$OUT/"
        py verify_qc
    ) >"$OUT/qc.log" 2>&1 &
    QC=$!
    echo "WORKERS stage=$ST pg=$PG qc=$QC"
    while kill -0 "$ST" 2>/dev/null || kill -0 "$PG" 2>/dev/null || kill -0 "$QC" 2>/dev/null; do
        echo "=== $(date -Iseconds) ==="
        for f in "$OUT"/{stage,pg,qc}.log; do echo "--- $(basename "$f")"; tail -3 "$f" || true; done
        free -h | grep -E 'Mem|Swap'; df -h "$OUT" | tail -1
        sleep 60
    done
    s=0; p=0; q=0
    wait "$ST" || s=$?; wait "$PG" || p=$?; wait "$QC" || q=$?
    echo "WORKER_RC stage=$s pg=$p qc=$q"
    if ((s || p || q)); then exit 75; fi
    ;;
status|collect) status ;;
*) echo "Uso: $0 start [deadline_epoch] | status | collect"; exit 2 ;;
esac
