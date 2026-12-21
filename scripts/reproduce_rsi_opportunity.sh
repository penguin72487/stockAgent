#!/usr/bin/env bash
# Run in the existing enrolled compute checkout. Read-only verification of the completed round.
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
export OPN="$PWD/artifacts/operations/rsi-demand-20261221"
export ACT="$PWD/artifacts/operations/rsi-opportunity-20261221"
export UNIT="$WORK/tools-v4" NEWSTUDY="$ACT/tools-overnight" JOB="$ACT/tools-intraday-v2"
export POLARS_MAX_THREADS=4
export PYTHONPATH="$NEWSTUDY/scripts:$NEWSTUDY/stockagent/research:$UNIT/stockagent/research:$UNIT/scripts:$NEW/stockagent/research:$NEW/scripts:$ARCH:$ARCH/scripts"
# Verify frozen source, study and numerical outputs before reading either experiment.
for kind in overnight day-v2 reserve-v2; do
    sha256sum --status --check "$ACT/$kind.sha256"
done
for kind in overnight intraday-v2 cost-v2 reserve-v2 compare branch e2e; do
    (cd "$ACT/tools-$kind" && sha256sum --status --check "artifacts/operations/rsi-opportunity-20261221/tools-$kind.sha256")
done
night="$(run_fintech_python -B -P "$NEWSTUDY/scripts/run_rsi_opportunity.py" plan)"
test "$night" = "9654547eefbbb7545c932d17663cf6f9ec665a058f34776dacfb05925b3cf746"
export POLARS_MAX_THREADS=2
export PYTHONPATH="$JOB/scripts:$JOB/stockagent/research:$src:$src/scripts"
day="$(run_fintech_python -B -P "$JOB/scripts/run_rsi_intraday.py" plan)"
test "$day" = "f47924af1e92d8f1e20682432ba195d091c355b2989e7b3abe3bec719238ee66"
printf 'verified peer %s\novernight %s\nintraday %s\n' "$CONTAINER_ID" "$night" "$day"
