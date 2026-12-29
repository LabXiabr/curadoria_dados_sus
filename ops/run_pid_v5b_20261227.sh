#!/usr/bin/env bash
set -euo pipefail
umask 077
test "$(hostname -s)" = bureta

REF=a96f1431dec633380e695a89bacff19b741daef5
URL="https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops"
PY="$HOME/.venvs/suslabx-identidade/bin/python"
DIR="$HOME/pid_v5b_exec"
OUT=/dados/abertos/suslabx/state/identity/pid_v5b_20261227
CACHE="/var/tmp/erlen_v5b_${UID}"
PACK="$HOME/pid_v5b_resultados_20261227.tar.gz"
ARQ=suslabx_pid_v5b_overnight.py

test -x "$PY"
if pgrep -af '[p]ython.*suslabx_pid_v5[ab]_(integral|sp_fast|overnight)\.py'; then
    echo "Ha uma V5A/V5B em execucao. Nao iniciar simultaneamente."
    exit 2
fi
mkdir -p "$DIR" "$OUT" "$CACHE"
chmod 700 "$DIR" "$OUT" "$CACHE"
exec 9>"$DIR/.launcher.lock"
flock -n 9 || { echo 'Outro launcher ativo'; exit 2; }
cd "$DIR"

finish() {
    rc=$?
    trap - EXIT
    set +e
    if test -s "$DIR/$ARQ"; then
        "$PY" "$ARQ" --output "$OUT" --pack "$PACK"
        pack_rc=$?
    else
        pack_rc=1
    fi
    echo "=== ERLEN_PID V5B ENCERRADA: executor=$rc exportacao=$pack_rc ==="
    date
    test ! -s "$OUT/status.json" || cat "$OUT/status.json"
    test ! -s "$PACK" || ls -lh "$PACK"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== ERLEN_PID V5B encerrada (%s), exportacao=%s ===\n%s\n' "$rc" "$pack_rc" "$PACK" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    exit "$rc"
}
trap finish EXIT

hostname
date
findmnt -T "$CACHE"
df -h "$CACHE" "$OUT"
free -h

for F in \
    suslabx_med_trajetoria_v2.py suslabx_med_trajetoria_v3.py \
    suslabx_pid_v4b_cep.py suslabx_pid_v4c_rejeitor.py suslabx_pid_v4d_suite.py \
    suslabx_pid_v4e_shift.py suslabx_pid_v4f_factorial.py suslabx_pid_v4g_escala.py \
    suslabx_pid_v4h_cache.py suslabx_pid_v4j_complemento.py suslabx_pid_v4k_economica.py \
    suslabx_pid_v4l_seletor.py suslabx_pid_v4m_expansao.py suslabx_pid_v4n_transport.py \
    suslabx_pid_v4o_pcdt.py suslabx_pid_v4p_rejeicao.py suslabx_pid_v4q_consolidacao.py \
    suslabx_pid_v4r_homologacao.py suslabx_pid_v4s_temporal.py suslabx_pid_v4s_fastspill.py \
    suslabx_pid_v4t_especialistas.py suslabx_pid_v4u_consolidacao.py \
    suslabx_pid_v5a_integral.py suslabx_pid_v5a_sp_fast.py "$ARQ"
do
    curl -fsSL --retry 3 "$URL/$F" -o "$F.download"
    mv "$F.download" "$F"
done

sha256sum -c <<'EOF'
c7fe85ca9dcf1b93aeefdb59771491c414a178959dc5822b05769dc7b5b2695c  suslabx_pid_v5a_integral.py
cc2d65c33c39b6ea429e0b51d035b023e94c4ae38184a04119e2872c5327594a  suslabx_pid_v5a_sp_fast.py
1ec1080db828baf94b30891d15d5c550fd4f53ab40b48100fcd0697f15907215  suslabx_pid_v4d_suite.py
982d6fbec42bebfbf15d00758829d5f42b4b663e13f3efbbf973fe2189a4b9cd  suslabx_pid_v5b_overnight.py
EOF

"$PY" -m py_compile ./*.py
"$PY" -u "$ARQ" --self-test
echo "=== V5B OVERNIGHT ==="
# The phase guards stop starting new work at ten hours. The outer timeout
# bounds unusually long SQL/fit steps and still permits the export trap.
timeout --signal=INT --kill-after=60s 630m "$PY" -u "$ARQ" \
    --output "$OUT" --cache "$CACHE" \
    --budget-min 600 --go-long-min 85 --sp-long-min 145 --go-index-min 60 \
    --fit-groups 10000 --gate-groups 15000 --cal-groups 20000 --trees 160 \
    --memory 20GB --index-threads 3 --index-shards 32 --ml-threads 8 \
    --min-free-gib 5 --max-rss-gib 25 --max-cache-gib 180
