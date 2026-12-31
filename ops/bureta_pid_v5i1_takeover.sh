#!/usr/bin/env bash
# Coordinator-only handoff; never restart or signal worker executors.
set -Eeuo pipefail
umask 077
H=$(hostname -s)
SELF=$(readlink -f "$0")
ROOT="$HOME/Downloads/erlen_pid_v5i1"
WORKER=bequer_pid_v5i1_20261231.sh
WORKER_SHA=fd670eee26de356e3860e4a8d060a532bb2238872299be9846cfcd29f09083db
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
SCP=(scp -q -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=2)
die(){ echo "ERRO: $*" >&2; exit 2; }
valid_id(){ [[ "$1" =~ ^[0-9]{8}_[0-9]{6}$ ]]; }
remaining(){ echo $(( (DEADLINE-$(date +%s))/60 )); }
stage_name(){ case "$1" in prepare|recent|source|adjacent) echo bureta;; iq|iq-recent|routes) echo pipeta;; *) return 2;; esac; }
remote(){ local host=$1; shift; if [[ "$host" == "$H" ]]; then bash -c "$1"; else "${SSH[@]}" "$host" "$1"; fi; }
fetch(){ local src=$1 dst=$2 host=${1%%:*} file=${1#*:}; if [[ "$host" == "$H" ]]; then cp -- "$HOME/$file" "$dst"; else "${SCP[@]}" "$src" "$dst"; fi; }
load(){
    RUN=$1; valid_id "$RUN" || die "run inválido"
    D="$ROOT/$RUN"; REM="pid_v5i1_exec_$RUN"
    PARENT=$(cat "$D/parent_run.txt"); PIN=$(cat "$D/code.sha256"); DEADLINE=$(cat "$D/deadline.txt")
    valid_id "$PARENT" && [[ "$PIN" =~ ^[a-f0-9]{64}$ ]] && [[ "$DEADLINE" =~ ^[0-9]+$ ]] || die "metadados inválidos"
}
preflight(){
    for host in bureta pipeta; do
        remote "$host" "test \$(hostname -s) = '$host' && cd \$HOME/$REM && printf '%s  %s\\n%s  %s\\n' '$WORKER_SHA' '$WORKER' '$PIN' suslabx_pid_v5i_referencia.py | sha256sum -c -"
    done
}
identity(){
    python3 - "$1" "$RUN" "$PARENT" "$PIN" "$DEADLINE" "$WORKER" <<'PY'
import sys, pathlib
pid,run,parent,pin,deadline,worker=sys.argv[1:]
try:
    a=pathlib.Path('/proc',pid,'cmdline').read_bytes().decode().rstrip('\0').split('\0')
    assert len(a)==7 and pathlib.Path(a[1]).name==worker and a[2:]==['queue',run,parent,pin,deadline]
except (OSError,AssertionError,IndexError):sys.exit(1)
PY
}
queue_status(){
    python3 - "$D/queue_status.json" "$RUN" "$PARENT" "$PIN" "$DEADLINE" "$1" "${2:-}" <<'PY'
import os,json,sys,datetime
p,run,parent,pin,deadline,status,stage=sys.argv[1:]
now=datetime.datetime.now().astimezone()
x=dict(run_id=run,parent_run=parent,coordinator='bureta',algorithm='V5I.1',algorithm_sha256=pin,data_edition='V5H '+parent,processing_started=run,updated=now.isoformat(),deadline=datetime.datetime.fromtimestamp(int(deadline)).astimezone().isoformat(),status=status,stage=stage,production_assignments=0,test_consumed=False,independent_test_required=True,monitor_url='https://dev.labx.ia.br/erlen-pid/',validation_status='EXPERIMENTAL_NOT_HOMOLOGATED',validation_metrics_source='verified aggregate result archives; no assumed metrics for pending stages')
t=p+'.tmp';open(t,'w').write(json.dumps(x,indent=2)+'\n');os.replace(t,p)
PY
}
case "${1:-}" in
transfer)
    [[ "$H" == bequer ]] || die "execute no Bequer"
    load "${2:-$(cat "$ROOT/latest_run.txt")}"
    exec 8>"$ROOT/.handoff.lock"; flock -n 8 || die "outra transferência ativa"
    OLD=$(cat "$D/queue.pid"); [[ "$OLD" =~ ^[1-9][0-9]*$ ]] && identity "$OLD" || die "PID não corresponde à fila original"
    (( $(remaining) >= 15 )) || die "janela encerrada"
    preflight
    # Copy the standalone coordinator, not the worker code.
    remote bureta "umask 077; mkdir -p \$HOME/Downloads/erlen_pid_v5i1; test ! -e \$HOME/Downloads/erlen_pid_v5i1/$RUN"
    "${SCP[@]}" "$SELF" "bureta:$REM/$(basename "$SELF")"
    HASH=$(sha256sum "$SELF" | awk '{print $1}')
    remote bureta "cd \$HOME/$REM && printf '%s  %s\\n' '$HASH' '$(basename "$SELF")' | sha256sum -c - && ssh -o BatchMode=yes -o ConnectTimeout=10 pipeta 'test \$(hostname -s) = pipeta'"
    FROZEN=0; RETIRED=0
    cleanup(){
        local rc=$?
        if ((FROZEN && !RETIRED)); then
            if identity "$OLD"; then kill -CONT "$OLD" || true; fi
            echo "TRANSFERÊNCIA NÃO CONFIRMADA: fila original retomada no Bequer." >&2
        elif ((RETIRED && rc)); then
            echo "Fila antiga encerrada, executores intactos. Confira o candidato na Bureta antes de ativar HANDOFF_GO." >&2
            echo "ssh bureta 'touch ~/Downloads/erlen_pid_v5i1/$RUN/HANDOFF_GO'" >&2
        fi
        exit "$rc"
    }
    trap cleanup EXIT
    trap 'exit 130' INT TERM
    echo "Aguardando intervalo seguro da fila (até 3 minutos)..."
    for ((i=0;i<180;i++)); do
        identity "$OLD" || die "fila original deixou de existir"
        # Freeze only at a known sleep boundary, never a worker or ssh process.
        children=$(ps --ppid "$OLD" -o args= 2>/dev/null | sed 's/^[[:space:]]*//' || true)
        if [[ "$children" =~ ^sleep[[:space:]]+120$ ]]; then
            kill -STOP "$OLD"; FROZEN=1
            state=$(ps -p "$OLD" -o stat=)
            children=$(ps --ppid "$OLD" -o args= 2>/dev/null | sed 's/^[[:space:]]*//' || true)
            if [[ "$state" == T* ]] && { [[ -z "$children" ]] || [[ "$children" =~ ^sleep[[:space:]]+120$ ]]; }; then break; fi
            kill -CONT "$OLD"; FROZEN=0
        fi
        sleep 1
    done
    ((FROZEN)) || die "não foi possível congelar a fila em intervalo seguro"
    echo "Fila antiga congelada; copiando somente estado e agregados..."
    "${SCP[@]}" -rp "$D" "bureta:Downloads/erlen_pid_v5i1/"
    remote bureta "set -e; umask 077; cd \$HOME/Downloads/erlen_pid_v5i1/$RUN; mv queue.pid queue.bequer.pid; nohup bash \$HOME/$REM/$(basename "$SELF") adopt '$RUN' </dev/null >>monitor.log 2>&1 &"
    ready=0
    for ((i=0;i<90;i++)); do
        if remote bureta "cd \$HOME/Downloads/erlen_pid_v5i1/$RUN && test -s HANDOFF_READY && kill -0 \$(cat queue.pid)"; then ready=1; break; fi
        sleep 1
    done
    ((ready)) || die "candidato não ficou pronto; nenhum executor foi interrompido"
    identity "$OLD" || die "identidade da fila mudou"
    [[ $(ps -p "$OLD" -o stat=) == T* ]] || die "fila original não está congelada"
    # Retire only the exact stopped coordinator. Its detached workers live remotely.
    kill -KILL "$OLD"; RETIRED=1; FROZEN=0
    remote bureta "cd \$HOME/Downloads/erlen_pid_v5i1/$RUN && touch HANDOFF_GO"
    for ((i=0;i<30;i++)); do
        if remote bureta "cd \$HOME/Downloads/erlen_pid_v5i1/$RUN && test -s HANDOFF_ACTIVE && kill -0 \$(cat queue.pid)"; then
            echo "HANDOFF_OK coordinator=bureta run=$RUN"
            printf '\aPode desligar o Bequer. Resultados e fila estão na Bureta.\n'
            exit 0
        fi
        sleep 1
    done
    die "não foi possível confirmar ativação remota"
    ;;
adopt)
    [[ "$H" == bureta ]] || die "coordenador deve estar na Bureta"
    load "${2:?}"
    exec 9>"$ROOT/.queue.lock"; flock -n 9 || die "fila já ativa na Bureta"
    preflight
    # The current stage must have a recorded PID in each lane; do not recreate it.
    test -s "$D/recent.pid" && test "$(cat "$D/recent.pid")" -gt 0 || die "sem PID da etapa recent"
    test -s "$D/iq-recent.pid" && test "$(cat "$D/iq-recent.pid")" -gt 0 || die "sem PID iq-recent"
    echo "$$" >"$D/queue.pid"
    echo "$(date -Iseconds)" >"$D/HANDOFF_READY"
    for ((i=0;i<300;i++)); do test ! -e "$D/HANDOFF_GO" || break; sleep 1; done
    test -e "$D/HANDOFF_GO" || die "ativação não recebida"
    echo "$RUN" >"$ROOT/latest_run.txt"
    queue_status RUNNING ADOPTED
    echo "$(date -Iseconds)" >"$D/HANDOFF_ACTIVE"
    echo "=== COORDENADOR BURETA ATIVO $RUN $(date -Iseconds) ==="
    STAGE=ADOPT
    trap 'rc=$?; if ((rc)); then queue_status FAILED "$STAGE"; echo "COORDINATOR_FAILED rc=$rc"; fi' EXIT
    launch(){
        local mode=$1 host file result
        host=$(stage_name "$mode")
        file="pid_v5i1_${host}_${RUN}_${mode}"
        if test -s "$D/$mode.pid"; then return 0; fi
        if (( $(remaining)<15 )); then echo "SKIP_WINDOW $mode"; return 75; fi
        # Intent protects against an SSH disconnect after launch; never retry blindly.
        if test -f "$D/$mode.intent"; then
            echo "AMBIGUOUS_LAUNCH $mode; manual verification required"; return 76
        fi
        touch "$D/$mode.intent"
        if ! result=$(remote "$host" "umask 077; test ! -e \$HOME/${file}_FIM.txt || exit 76; nohup bash \$HOME/$REM/$WORKER worker '$RUN' '$PARENT' '$mode' '$PIN' '$DEADLINE' </dev/null >\$HOME/$file.log 2>&1 & echo \$!"); then
            echo "LAUNCH_UNCERTAIN $mode"; return 76
        fi
        [[ "$result" =~ ^[1-9][0-9]*$ ]] || return 76
        printf '%s\n' "$result" >"$D/$mode.pid.tmp"
        mv "$D/$mode.pid.tmp" "$D/$mode.pid"
        echo "LAUNCH $host $mode PID=$result"
    }
    poll(){
        local mode=$1 host pid file x ok=0
        host=$(stage_name "$mode"); pid=$(cat "$D/$mode.pid")
        file="pid_v5i1_${host}_${RUN}_${mode}"
        if test -f "$D/$mode.ok"; then echo "$mode já coletado"; return 0; fi
        echo "====== $host $mode $(date -Iseconds) ======"
        if ! x=$(remote "$host" "bash -s -- '$RUN' '$mode' '$pid'" <<'EOF'
set -u
H=$(hostname -s); RUN=$1; MODE=$2; PID=$3
OUT="/var/tmp/erlen_v5i1_${H}_ferre"; FILE="pid_v5i1_${H}_${RUN}_${MODE}"
cat "$OUT/status.json" 2>/dev/null || true
free -h | grep -E 'Mem|Swap'
df -h /var/tmp | tail -1
sensors 2>/dev/null | grep -E 'Tctl|Composite' || true
tail -10 "$HOME/$FILE.log" 2>/dev/null || true
if test -s "$HOME/${FILE}_FIM.txt"; then echo __FINISHED__
elif [[ "$PID" =~ ^[0-9]+$ ]] && ps -p "$PID" -o args= | grep -F " worker $RUN " | grep -Fq " $MODE "; then echo __ACTIVE__
else echo __NO_EXECUTOR__; fi
EOF
); then echo SSH_WAIT; return 1; fi
        echo "$x"
        if grep -qx __FINISHED__ <<<"$x"; then
            for ext in FIM.txt resultados.tar.gz; do
                if ! fetch "$host:${file}_$ext" "$D/${file}_$ext.incoming"; then
                    echo "EXPORT_WAIT $host $mode $ext"
                    if [[ "$ext" == resultados.tar.gz ]] && test -s "$D/${file}_FIM.txt" && grep -Eq 'exportacao=[1-9][0-9]*' "$D/${file}_FIM.txt"; then touch "$D/$mode.failed"; return 2; fi
                    return 1
                fi
                if [[ "$ext" == resultados.tar.gz ]]; then tar -tzf "$D/${file}_$ext.incoming" >/dev/null || return 1; fi
                mv "$D/${file}_$ext.incoming" "$D/${file}_$ext"
            done
            fetch "$host:$file.log" "$D/" || true
            if grep -q 'executor=0 exportacao=0' "$D/${file}_FIM.txt"; then
                touch "$D/$mode.ok"; printf '\a=== %s %s CONCLUÍDO / COLETADO ===\n' "$host" "$mode"; return 0
            else touch "$D/$mode.failed"; return 2; fi
        elif grep -qx __NO_EXECUTOR__ <<<"$x"; then
            if test -f "$D/$mode.missing"; then
                fetch "$host:$file.log" "$D/" || true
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
        remote "$mh" "cat /var/tmp/erlen_v5i1_${mh}_ferre/$marker" | python3 -c 'import json,sys;x=json.load(sys.stdin);assert x["parent_run"]==sys.argv[1] and x["code"]==sys.argv[2]' "$PARENT" "$PIN"
    }
    # State machine. Each host advances immediately when its own prerequisite
    # finishes, regardless of the other host's speed. Independent prep failure
    # never blocks the full census.
    check_mode(){
        local m=$1 rc=0
        if test -f "$D/$m.failed"; then return 2; fi
        if test -f "$D/$m.verified"; then return 0; fi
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
        local m=$1 rc=0
        if test -f "$D/$m.verified" || test -f "$D/$m.failed" || test -s "$D/$m.pid"; then return 0; fi
        launch "$m" || rc=$?
        if ((rc==75)); then touch "$D/$m.failed"; return 1; fi
        if ((rc)); then echo "HALT_LAUNCH_UNCERTAIN $m"; exit 76; fi
    }
    # Resume from most advanced actually started stage; flags from original
    # coordinator are authoritative. Never restart a stage with a PID.
    b=recent
    for m in adjacent source; do if test -e "$D/$m.pid" || test -e "$D/$m.failed" || test -e "$D/$m.verified"; then b=$m; fi; done
    p=iq-recent
    if test -e "$D/iq.pid" || test -e "$D/iq.failed" || test -e "$D/iq.verified"; then p=iq; fi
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
status|collect)
    [[ "$H" == bureta ]] || die "consultar na Bureta por SSH"
    load "${2:-$(cat "$ROOT/latest_run.txt")}"
    cat "$D/queue_status.json" 2>/dev/null || true
    echo "=== COORDENADOR ==="; ps -p "$(cat "$D/queue.pid")" -o pid,etime,stat,args || true
    for host in bureta pipeta; do
        echo "=== $host ==="
        remote "$host" 'H=$(hostname -s); cat "/var/tmp/erlen_v5i1_${H}_ferre/status.json" 2>/dev/null || true; free -h; df -h /var/tmp | tail -1' || true
    done
    tail -25 "$D/monitor.log" || true
    ls -lh "$D"/*tar.gz "$D"/*FIM.txt 2>/dev/null || true
    ;;
*) die 'Uso: transfer RUN (Bequer) | adopt RUN (interno) | status RUN (Bureta)' ;;
esac
