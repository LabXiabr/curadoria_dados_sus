#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = bureta
REF=fcf63ef8de37006fa1dd317480fb40bc7b240226
URL="https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops"
PY="$HOME/.venvs/suslabx-identidade/bin/python"
DIR="$HOME/pid_v5b_distribuido_exec"
OUT=/dados/abertos/suslabx/state/identity/pid_v5b_20261227
CACHE="/var/tmp/erlen_v5b_${UID}"
BUNDLE=/var/tmp/erlen_v5b_dev_bundle_ferre
REMOTE=ferre@192.168.88.11
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10)
RSH='ssh -o BatchMode=yes -o ConnectTimeout=10'
PACK="$HOME/pid_v5b_bureta_resultados_20261227.tar.gz"
PIPLOG=pid_v5b_pipeta_20261227.log
ARQ=suslabx_pid_v5b_overnight.py
DIST=suslabx_pid_v5b_distribuido.py
ALLOW="${ERLEN_ALLOW_VENV:-0}"

test -x "$PY"
command -v rsync >/dev/null
mkdir -p "$DIR" "$OUT" "$CACHE"
chmod 700 "$DIR" "$OUT" "$CACHE"
exec 9>"$DIR/.launcher.lock"
flock -n 9 || { echo "Launcher ativo"; exit 2; }
if pgrep -af '[p]ython.*suslabx_pid_v5[ab]_(integral|sp_fast|overnight|distribuido)\.py'; then
    echo "Ha uma V5A/V5B ativa na bureta"; exit 2
fi

cd "$DIR"
finish() {
    rc=$?; trap - EXIT; set +e
    if test -s "$OUT/status.json"; then
        "$PY" "$ARQ" --output "$OUT" --pack "$PACK"; prc=$?
        cat "$OUT/status.json"
    else prc=1; fi
    echo "=== BURETA ENCERRADA: executor=$rc exportacao=$prc ==="
    date
    test ! -s "$PACK" || ls -lh "$PACK"
    if [[ -n "${ERLEN_NOTIFY_TTY:-}" && -c "$ERLEN_NOTIFY_TTY" && -w "$ERLEN_NOTIFY_TTY" && "$(stat -c '%u' "$ERLEN_NOTIFY_TTY")" == "$UID" ]]; then
        printf '\n\a=== V5B BURETA encerrada (%s), pacote: %s ===\n' "$rc" "$PACK" > "$ERLEN_NOTIFY_TTY" 2>/dev/null || true
    fi
    exit "$rc"
}
trap finish EXIT

echo "=== PREFLIGHT PIPETA ==="
"${SSH[@]}" "$REMOTE" 'bash -s' <<'REMOTE'
set -euo pipefail
umask 077
test "$(hostname -s)" = pipeta
command -v rsync >/dev/null
if pgrep -af '[p]ython.*suslabx_pid_v5[ab]_(integral|sp_fast|overnight|distribuido)\.py'; then
    echo 'Ha uma V5A/V5B ativa na pipeta'; exit 2
fi
for D in "$HOME/pid_v5b_distribuido_exec" /var/tmp/erlen_v5b_dev_bundle_ferre /var/tmp/erlen_v5b_pipeta_ferre; do
    test ! -L "$D"; mkdir -p "$D"; chmod 700 "$D"; test "$(stat -c %u "$D")" = "$UID"
done
hostname
findmnt -T /var/tmp
df -h /var/tmp
free -h
REMOTE

echo "=== CODIGO FIXADO ==="
for F in \
    suslabx_med_trajetoria_v2.py suslabx_med_trajetoria_v3.py \
    suslabx_pid_v4b_cep.py suslabx_pid_v4c_rejeitor.py suslabx_pid_v4d_suite.py \
    suslabx_pid_v4e_shift.py suslabx_pid_v4f_factorial.py suslabx_pid_v4g_escala.py \
    suslabx_pid_v4h_cache.py suslabx_pid_v4j_complemento.py suslabx_pid_v4k_economica.py \
    suslabx_pid_v4l_seletor.py suslabx_pid_v4m_expansao.py suslabx_pid_v4n_transport.py \
    suslabx_pid_v4o_pcdt.py suslabx_pid_v4p_rejeicao.py suslabx_pid_v4q_consolidacao.py \
    suslabx_pid_v4r_homologacao.py suslabx_pid_v4s_temporal.py suslabx_pid_v4s_fastspill.py \
    suslabx_pid_v4t_especialistas.py suslabx_pid_v4u_consolidacao.py \
    suslabx_pid_v5a_integral.py suslabx_pid_v5a_sp_fast.py "$ARQ" "$DIST"
do
    curl -fsSL --retry 3 "$URL/$F" -o "$F.download"
    mv "$F.download" "$F"
done
cat > SHA256SUMS <<'EOF'
c7fe85ca9dcf1b93aeefdb59771491c414a178959dc5822b05769dc7b5b2695c  suslabx_pid_v5a_integral.py
cc2d65c33c39b6ea429e0b51d035b023e94c4ae38184a04119e2872c5327594a  suslabx_pid_v5a_sp_fast.py
1ec1080db828baf94b30891d15d5c550fd4f53ab40b48100fcd0697f15907215  suslabx_pid_v4d_suite.py
96e3a3ec11b713ca298b4a24f3836c0273eef3c4a92c1eaa71594fea33bb16b1  suslabx_pid_v5b_overnight.py
3d1653af320150fcf36ef95041d0818becdc63aaf0e46186746863e6e3dd0818  suslabx_pid_v5b_distribuido.py
EOF
sha256sum -c SHA256SUMS
"$PY" -m py_compile ./*.py
"$PY" -u "$DIST" self-test
"$PY" - <<'PY' > requirements.txt
import importlib.metadata
for name in ('duckdb','numpy','pandas','scikit-learn','scipy','joblib','threadpoolctl'):
    print(name+'=='+importlib.metadata.version(name))
PY

cat > run_pipeta.sh <<'PIP'
#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
test "$(hostname -s)" = pipeta
cd "$HOME/pid_v5b_distribuido_exec"
PY="$1"
ARCH="$HOME/pid_v5b_pipeta_resultados_20261227.tar.gz"
exec 9> .worker.lock
flock -n 9 || { echo "worker ativo"; exit 2; }
finish() {
    rc=$?; trap - EXIT; set +e
    "$PY" -u suslabx_pid_v5b_distribuido.py pack --archive "$ARCH"; prc=$?
    echo "=== PIPETA ENCERRADA: executor=$rc exportacao=$prc ==="
    date
    test ! -s /var/tmp/erlen_v5b_pipeta_ferre/status.json || cat /var/tmp/erlen_v5b_pipeta_ferre/status.json
    test ! -s "$ARCH" || ls -lh "$ARCH"
    exit "$rc"
}
trap finish EXIT
sha256sum -c SHA256SUMS
"$PY" -m py_compile ./*.py
"$PY" -u suslabx_pid_v5b_distribuido.py self-test
timeout --signal=INT --kill-after=60s 630m "$PY" -u suslabx_pid_v5b_distribuido.py worker \
    --budget-min 600 --go-min 220 --fit-groups 10000 --gate-groups 15000 --cal-groups 20000 \
    --trees 160 --ml-threads 8 --memory 16GB --max-rss-gib 24 --min-free-gib 5
PIP
chmod 700 run_pipeta.sh

# Transfer only source code and pinned dependency metadata first.
rsync -a -e "$RSH" --chmod=D700,F600 ./*.py SHA256SUMS requirements.txt run_pipeta.sh \
    "$REMOTE:pid_v5b_distribuido_exec/"
PIP_PY=$("${SSH[@]}" "$REMOTE" 'bash -s' -- "$ALLOW" <<'REMOTE'
set -euo pipefail
cd "$HOME/pid_v5b_distribuido_exec"
want=$(awk -F'==' '$1=="duckdb"{print $2}' requirements.txt)
# Prefer an existing environment; never change it.
for P in "$HOME/.venvs/suslabx-identidade/bin/python" "$HOME/.venvs"/bin/python "$HOME/.venvs"/*/bin/python /usr/bin/python3; do
    test -x "$P" || continue
    if "$P" -c 'import duckdb,numpy,pandas,sklearn,scipy,joblib,threadpoolctl,sys; assert duckdb.__version__==sys.argv[1]' "$want" >/dev/null 2>&1; then
        printf '%s\n' "$P"; exit 0
    fi
done
if test "$1" != 1; then
    echo 'Nenhum ambiente Python correspondente. Autorize ERLEN_ALLOW_VENV=1 para criar apenas uma venv isolada.' >&2
    exit 3
fi
VENV="$HOME/.venvs/erlen-v5b-distribuido"
python3 -m venv "$VENV" >&2
"$VENV/bin/python" -m pip install --only-binary=:all: -r requirements.txt >&2
"$VENV/bin/python" -c 'import duckdb,numpy,pandas,sklearn,scipy,joblib,threadpoolctl,sys; assert duckdb.__version__==sys.argv[1]' "$want"
printf '%s\n' "$VENV/bin/python"
REMOTE
)
echo "PIPETA_PYTHON $PIP_PY"
"${SSH[@]}" "$REMOTE" 'bash -s' -- "$PIP_PY" <<'REMOTE'
set -euo pipefail
cd "$HOME/pid_v5b_distribuido_exec"
sha256sum -c SHA256SUMS
"$1" -u suslabx_pid_v5b_distribuido.py self-test
REMOTE

echo "=== EXPORTACAO DEV RESTRITA ==="
"$PY" -u "$DIST" prepare
test -s "$BUNDLE/bundle.json"
echo "=== TRANSFERENCIA PARA NVME DA PIPETA ==="
rsync -a --checksum --partial --info=progress2 --chmod=D700,F600 -e "$RSH" \
    "$BUNDLE/GO" "$BUNDLE/SP" "$BUNDLE/bundle.json" "$REMOTE:$BUNDLE/"

echo "=== INICIO PIPETA ==="
"${SSH[@]}" "$REMOTE" 'bash -s' -- "$PIP_PY" "$PIPLOG" <<'REMOTE'
set -euo pipefail
umask 077
cd "$HOME/pid_v5b_distribuido_exec"
nohup bash run_pipeta.sh "$1" </dev/null > "$HOME/$2" 2>&1 &
echo "PIPETA_PID $!"
REMOTE

echo "=== INICIO BURETA: INDEX ONLY ==="
date
timeout --signal=INT --kill-after=60s 630m "$PY" -u "$ARQ" \
    --index-only --output "$OUT" --cache "$CACHE" \
    --budget-min 600 --go-index-min 55 --fit-groups 10000 --gate-groups 15000 --cal-groups 20000 \
    --trees 160 --memory 20GB --index-threads 3 --index-shards 32 \
    --ml-threads 8 --min-free-gib 5 --max-rss-gib 25 --max-cache-gib 180
