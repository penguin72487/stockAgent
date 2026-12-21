#!/usr/bin/env bash
# Run in the existing enrolled compute checkout. The closed search cannot be relaunched here.
set -euo pipefail
umask 077
test "${CONTAINER_ID:-}" = 64811964
cd /root/stockAgent
op=artifacts/operations/rsi-composition-20261221-v2
src="$(dirname "$(jq -er .path "$op/accepted.json")")/remote-acceptance/source"
export FINTECH_ENV_PATH="$(jq -er .prefix artifacts/operations/futures-clock-forward-20261208/runtime-selection.json)"
source "$src/scripts/runtime_env.sh"
export HOME_REPO="$PWD" DATA="$PWD/data_rsi_policy_20261221_v1"
export ARCH="$PWD/artifacts/operations/rsi-policy-20261221/source-v2" NEW="$PWD/artifacts/operations/rsi-demand-20261221/source-v2" WORK="$PWD/artifacts/operations/rsi-inventory-20261221"
export CUDA_VISIBLE_DEVICES='' PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export TOKENIZERS_PARALLELISM=false HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1
mode="${1:-plan}"
export UNIT="$WORK/tools-v4"
pin=d6c20de9688b89741387bab59c8664504c5f9be77a10d4d887efa1fe03eab679
if [[ "$mode" == historical ]]; then
    export UNIT="$WORK/tools-v2"
    pin=2442b710b514c3d8aeb6a9f1f2198c44b2244124e13f856ed73b28b12a0f1e7e
fi
export PYTHONPATH="$UNIT/stockagent/research:$UNIT/scripts:$NEW/stockagent/research:$NEW/scripts:$ARCH:$ARCH/scripts"
case "$mode" in
    historical|plan)
        actual="$(run_fintech_python -B -P "$UNIT/scripts/run_rsi_inventory.py" plan)"
        test "$actual" = "$pin"
        printf '%s\n' "$actual"
        ;;
    profile)
        time run_fintech_python -B -P "$UNIT/scripts/run_rsi_inventory.py" profile --expected "$pin" --out "${2:?fresh absolute evidence directory required}"
        ;;
    *) exit 2 ;;
esac
