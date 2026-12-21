#!/usr/bin/env bash
# The enrolled Vast release is intentionally independent of the mutable checkout.
set -euo pipefail
umask 077
test "${CONTAINER_ID:-}" = 64811964
cd /root/stockAgent
export HOME_REPO="$PWD"
export DATA="$PWD/data_rsi_policy_20261221_v1"
export ARCH="$PWD/artifacts/operations/rsi-policy-20261221/source-v2"
export OPN="$PWD/artifacts/operations/rsi-demand-20261221"
export NEW="$OPN/source-v2"
op=artifacts/operations/rsi-composition-20261221-v2
src="$(dirname "$(jq -er .path "$op/accepted.json")")/remote-acceptance/source"
export FINTECH_ENV_PATH="$(jq -er .prefix artifacts/operations/futures-clock-forward-20261208/runtime-selection.json)"
source "$src/scripts/runtime_env.sh"
export CUDA_VISIBLE_DEVICES='' PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export TOKENIZERS_PARALLELISM=false HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1
export PYTHONPATH="$NEW/stockagent/research:$NEW/scripts:$ARCH:$ARCH/scripts"
pin=9ce5c6955ae21822522f3b8d5fcf1364fc167a13a12d9f88bba93908edaf1805
case "${1:-plan}" in
    plan)
        actual="$(run_fintech_python -B -P "$NEW/scripts/run_rsi_demand.py" plan)"
        test "$actual" = "$pin"
        printf '%s\n' "$actual"
        ;;
    resume)
        test ! -e "artifacts/markets/tw_rsi_demand_20261221_v1/report.json"
        run_fintech_python -B -P "$NEW/scripts/run_rsi_demand.py" run --expected "$pin"
        ;;
    reload)
        run_fintech_python -B -P "$OPN/tools-replay/scripts/replay_rsi_demand.py" cpu --study "$pin" --receipt "${2:?new receipt path required}"
        ;;
    *) exit 2 ;;
esac
