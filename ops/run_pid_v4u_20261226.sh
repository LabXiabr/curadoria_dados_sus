#!/usr/bin/env bash
set -euo pipefail
umask 077
test "$(hostname -s)" = bureta
DIR="$HOME/pid_v4u_exec"
PY="$HOME/.venvs/suslabx-identidade/bin/python"
BASE=/dados/abertos/suslabx/state/identity
REF=d72b06326eb33f231ae3045d53f3885993b8073a
URL="https://raw.githubusercontent.com/LabXiabr/curadoria_dados_sus/$REF/ops"
ARQ=suslabx_pid_v4u_consolidacao.py
mkdir -p "$DIR"
chmod 700 "$DIR"
cd "$DIR"
exec 9>"$DIR/.launcher.lock"
flock -n 9 || { echo "V4U ja esta em execucao"; exit 1; }
if pgrep -af '[p]ython.*suslabx_pid_v4(s|t|u)_' ; then
    echo 'Outro executor esta ativo. Nao iniciar concorrente.'
    exit 1
fi
for F in suslabx_med_trajetoria_v2.py suslabx_med_trajetoria_v3.py \
    suslabx_pid_v4b_cep.py suslabx_pid_v4c_rejeitor.py suslabx_pid_v4d_suite.py \
    suslabx_pid_v4e_shift.py suslabx_pid_v4f_factorial.py suslabx_pid_v4g_escala.py \
    suslabx_pid_v4h_cache.py suslabx_pid_v4j_complemento.py suslabx_pid_v4k_economica.py \
    suslabx_pid_v4l_seletor.py suslabx_pid_v4m_expansao.py suslabx_pid_v4n_transport.py \
    suslabx_pid_v4o_pcdt.py suslabx_pid_v4p_rejeicao.py suslabx_pid_v4q_consolidacao.py \
    suslabx_pid_v4r_homologacao.py suslabx_pid_v4s_temporal.py suslabx_pid_v4s_fastspill.py \
    suslabx_pid_v4t_especialistas.py "$ARQ"
do
    curl -fsSL --retry 3 "$URL/$F" -o "$F.tmp"
    mv "$F.tmp" "$F"
done
echo "bff2b81f3ddf0fa7288d37592f73dbec41749b918f0abc017e544f8c30ceb879  $ARQ" | sha256sum -c -
"$PY" -m py_compile *.py
"$PY" -u "$ARQ" --check-dependencies
"$PY" -u "$ARQ" --self-test

# Use previous successful NVMe strategy without modifying any services.
export V4S_FAST_SPILL="/var/tmp/erlen_v4u_${UID}"
export V4S_SPILL_LIMIT_GB=220
export V4S_SPILL_RESERVE_GB=120
mkdir -p "$V4S_FAST_SPILL"
chmod 700 "$V4S_FAST_SPILL"
findmnt -T "$V4S_FAST_SPILL"
df -h "$V4S_FAST_SPILL"
test "$(df -B1 --output=avail "$V4S_FAST_SPILL" | tail -1)" -gt 340000000000

# No new installations; same params must be used on restart.
FAIL=0
for UF in GO SP; do
    OUT="$BASE/pid_v4u_${UF,,}_20261226"
    if test "$UF" = GO; then
        BUDGET=${V4U_GO_MIN:-100}
        KNOWN=20000; UNKNOWN=50000; CLUSTER=200000
    else
        BUDGET=${V4U_SP_MIN:-420}
        KNOWN=20000; UNKNOWN=50000; CLUSTER=300000
    fi
    echo "=== INICIO V4U $UF ==="
    date
    if "$PY" -u "$ARQ" --uf "$UF" --output "$OUT" \
        --known-cap "$KNOWN" --unknown-cap "$UNKNOWN" --chunk 10000 \
        --cluster-rows "$CLUSTER" --memory 22GB --ml-threads 10 --sql-threads 1 \
        --min-free-gib 4 --max-rss-gib 26 --budget-min "$BUDGET"
    then
        echo "=== ENCERRADO V4U $UF ==="
    else
        echo "=== ERRO V4U $UF: consulte status e log; continuando outra UF ==="
        FAIL=1
    fi
    date
done
"$PY" -u "$ARQ" --pack "$HOME/pid_v4u_resultados_20261226.tar.gz"
if test "$FAIL" -eq 0; then
    echo '=== FINALIZADO PROCESSAMENTO V4U (verifique status por UF) ==='
else
    echo '=== ENCERRADO V4U COM ERRO EM UMA UF (verifique status por UF) ==='
fi
date
exit "$FAIL"
