# Shared training and checkpoint lifecycle

This contract governs neural runners and resumable training. A bounded policy search can call the same financial engine directly. Record its input identities, budget, frozen selection and independent evaluation. Never present that as a completed neural fold.

Cross-node training recovery uses the original `train.py --resume`, not a second
trainer. Pin original source/config/runtime and source-release SHAs; preserve
group-last optimizer/scaler/scheduler/per-rank RNG/normalizer/early-stop state
with same-epoch curves. Weights-only transfer is not exact resume. A fresh target
must pass strict initialized CUDA and the original prepared/checkpoint ABI;
do not change world size/global batch or silently substitute today's builder.
New full checkpoint progress plus D readback, not Supervisor `running`, proves
recovery acceptance. Use the authorized target and fence the previous writer before launch. Scope and commands: [Vast training rescue](../vast_training_rescue_2026-10-13.md).

## Composition and transfer

For RSI-AQRS, accept reviewed model structures through an explicit interface.
Numeric training owns coefficients, selection and risk-constrained outputs.
Validate a saved model with the language runtime absent. Compare identical
observations, signed lots and account outcomes across the fit prefix,
continuous validation replay and reload. Record retrospective failure without
reselecting on it. See [the numerical pilot](../rsi_research_2026-12-21.md).

For paired numerical searches, test the saved training prefix against the
extended account calendar, including account-only days. Shared feature
computation requires identical observable values, eligibility and prior
margin at both clocks. Keep executions independent. A signed margin request
can differ from the held margin even without a new fill. Measure changes to
lot allocation with fixed coefficients alongside equally budgeted refits.
See [demand study and readback](../rsi_demand_2026-12-21.md).

For inventory decisions, distinguish a model's one-lot marginal value from
executed changes. Cross-fit predictors with matured labels using verified
contract transfers. Compare the same coefficients with and without the
inventory input. See [inventory decisions and throughput](../rsi_inventory_2026-12-21.md).

For [opportunity and holding-time studies](../rsi_opportunity_2026-12-21.md),
keep the horizon's maturity clock separate from first feasible exit, expiry,
right censoring and missing evidence. At a restart, check both the prior
account state and intervening settlement-only nodes. Use identical daily
quantities and an explicit P&L tolerance to validate a shortcut against
full-prefix replay. A fixed decision window, a retrospective holiday scope
and a market-wide liquidity constraint have different denominators. Report
each separately. A day strategy needs an actual intraday exit path and
residual accounting. A short predicted holding period is insufficient.
For blockwise refits, include the forecast scale, confidence gate and
action threshold in the time boundary. Perturb later fit labels and require
unchanged earlier predictions and orders. Check the first block separately.

For a learned mixture, check branch gradients, requested size, executable
integer quantities, and observed exposure separately on training-owned rows.
Use the declared seed and both clocks. A held position can span many
sessions without a new fill. A valid no-trade day is allowed. If an allocation
vanishes at the whole-unit boundary, diagnose scale, eligibility, financing and
execution capacity before changing the policy. Preserve the zero target and
the independent option to hold inventory. Reissue the policy ABI after changes.

For research-controller comparisons, freeze proposals before generating
transfer tasks. Verify raw answers independently. Report the comparator,
workload and timed boundary. Reused historical masks and fresh interventions
can test engineering transfer. Market performance needs separate prospective
evidence. See the [composition study](../rsi_composition_2026-12-21.md).

Compare adaptive and fixed planners on the same development evidence and
sealed queries. Record the chosen plan and actual implementation separately.
A deterministic memory fallback is not evidence of learned routing, and
identical plans cannot qualify a controller upgrade. Keep exact outcomes for
rejections, unknowns and admitted empty ranges distinct. The [as-of
study](../rsi_asof_2026-12-21.md) documents the owner, transfer and replay.
The [development planner](../../scripts/plan_rsi_asof_successor.py) reads a
verified, active research version and emits a proposal without launching it.
The [composition audit](../../scripts/audit_rsi_composition.py) reads the
separately pinned financial run. A passed retrospective comparison still
requires independent prospective evidence before admission to simulation.

## Trainer Executor Boundaries

- Append new experiments after all previously scheduled work, including already
  enrolled engineering comparisons. An explicit priority or insertion request
  sets a different order. The queue owner and the training page must agree on
  the order and on the predecessor that releases the new jobs.
- For a repair to an enrolled queue, resolve the running and waiting owners'
  pinned executable, source and runtime. Record which generations receive the
  repair and verify the effective trainer's release on the node. Change owners
  at a durable training boundary and preserve the original experiment requests.
- Final dated-futures reports reuse compatible compiled graphs. A compile-cache
  miss can take the same eager ledger path. After a recognized late compiler
  failure, a terminal checkpoint can supply a report-only resume. Verify the
  original weights, optimizer state, epoch curve, daily account and published
  fold before marking the case complete. The [recovery helper](../../stockagent/training/final_report_recovery.py)
  and [guard regression](../../test/test_futures_final_artifact_compiler.py) exercise these boundaries.
- Never guard a distributed phase rendezvous with a mutable shared-file
  existence check. Rank 0 owns checkpoint archival; every pending-fold rank
  enters the same phase even if the file is absent or was already moved by
  rank 0. Phase status payloads must validate rank and phase identity before
  proceeding, so a skipped phase cannot silently match the next collective.
- Checkpoint schema 1--4 construction/validation and ordered universe alignment
  are owned by `stockagent.training.checkpoint_contract`. Training may retain
  private compatibility aliases, but live/explainability code must not import
  trainer orchestration for these semantics. When present, the manifest's
  ordered symbols are authoritative; `symbol_position` is only a capacity hint
  and `daily_weights` is a legacy fallback. A model/data symbol-contract
  disagreement must fail closed.
- Checkpoints may opt into the self-contained
  `stockagent_checkpoint_manifest_json_v1` storage envelope. The canonical
  `stockagent.training.runtime.load_checkpoint` verifies its SHA256 and restores
  the original manifest before compatibility, rescue, inference or audit use;
  native older manifests remain supported. Do not interpret an encoded
  `experiment_manifest` directly from `torch.load`. The optional bounded CPU
  transport preserves tensor values, aliases, dtypes and optimizer/RNG state;
  atomic publication, fsync and safe CPU readback still apply. See
  [the measured checkpoint investigation](../training_quality_diagnosis_2026-10-15.md).
- An exact optimizer resume must restore persistent input-normalization buffers
  from the checkpoint together with model weights. Same-feature pretrained
  transfer may intentionally retain source RMS scales; never overwrite those
  buffers with a newly fitted target RMS during resume. Record fitted and
  effective scales separately. A historical resumed ablation with changed RMS
  is a confounded trajectory, not a clean architecture-only comparison. See
  `docs/tw_day_trade_v8_ofat_analysis_2026-09-23.md`.
- The optional `training.early_stopping_reference_epochs` decouples patience
  from the maximum `training.epochs`: a positive reference gives
  `ceil(reference * early_stopping_no_improve_ratio)` consecutive non-improving
  validation checks, subject to the runner's existing lower bound. Zero keeps
  the historical `ceil(epochs * ratio)` behavior and old fingerprint. A
  positive value is part of the checkpoint training contract; use a compatible
  new artifact root and reject incompatible optimizer resume. Reaching the
  maximum epochs is not evidence that early stopping or convergence occurred.
- Exact-feature FinancialTransformer transfer also supports a source and target
  without a continuous-feature bottleneck. Require identical ordered feature
  names and compatible state, and copy persistent RMS with the learned weights;
  do not insert a wide identity adapter solely to satisfy a loader. Guard the
  target exact account at epoch zero and rebuild the optimizer. See
  [the fold11 refinement study](../training_quality_diagnosis_2026-10-15.md).
- `day_trade_training_annual_episodes` and `day_trade_sub_lot_recovery` are
  opt-in research training contracts, each requiring a new artifact root and
  checkpoint fingerprint. Annual accounts reset only at the configured annual
  boundary with no held inventory or unpaid claims. Calendar mode preserves
  `calendar_year_first_session_fresh_capital_v2`; an explicit
  `lookback_shifted` experiment uses the full-panel observed-session period
  contract for both fold ownership and account resets, with a distinct
  checkpoint ABI. Never consume the owned first session a second time for
  lookback warmup. Validation/test retain their account lifecycle (their sample
  intervals still follow the selected split contract). See
  [shifted annual ablations](../tw_scale_cash_annual_fold10_selected_2026-10-08.md).
  Sub-lot recovery changes backward only
  and must reuse source-backed FIFO opportunity/fee math, preserve all exact
  forward values, and remain disabled during evaluation. Never silently add
  either mechanism to an existing directional or architecture ablation. See
  `docs/tw_day_trade_v8_training_mechanisms_2026-09-23.md`.
- A temporal-basis OFAT with an empty target family list is an incompatible
  basis ABI when its pretrained source has any basis encoder, PCA/KLT bank, or
  nonempty family metadata. Do not reuse source basis overrides merely because
  the target has no fitting work. Fit/record the empty target selection and
  allow only explicitly reported compatible pretrained tensors to transfer;
  an epoch-zero account guard still decides whether that initialization is
  acceptable. A failed attempt may have left source-basis metadata in the
  target artifact, so the corrected run must overwrite it with an empty-basis
  receipt. Treat deterministic basis-configuration exceptions as non-retryable.
- Neural training has one lazy `WindowedSplitTensors` executor per process. The
  single-device and torchrun DDP variants share the same canonical model, loss,
  side masks, fees, and stateful backtest semantics.
- A contiguous fixed-shape batch may use `forward_from_panel_slab`; unsupported,
  non-contiguous, or auxiliary-output cases materialize the window inside that same
  guarded executor. These are input representations, not separate loss/backtest
  implementations.
- LightGBM/XGBoost intentionally retain a separate CPU materialized fit/evaluation
  route because they are a different algorithm family. Do not add another neural
  DataLoader or single-process multi-GPU executor.
- The loss path is canonical `risk_aware_loss` plus `run_backtest_torch`; compile it
  when useful, but do not add an alternate return formula.
- Keep `tw_minute` and TX/TXO tick training sessions in strict chronological
  order; do not shuffle the day axis. The canonical progress UI reports
  processed sessions and optimizer batches, while `batch_date` is only an audit
  field. A sample-order change alters the optimizer trajectory and must
  invalidate resume.
- Every neural product/frequency runner must use
  `stockagent.training.lifecycle`: one `TrainingArtifactLayout`, root
  `run_manifest.json`, fixed-envelope `progress.json`, normalized flat
  `epoch_curve.jsonl`, and canonical fold `mode_artifact_contract.json`.
  Compatibility manifest filenames may mirror the canonical manifest but must
  not evolve a second schema. A completed mode smoke test must pass
  `validate_completed_training_artifacts`; mode-specific details belong in
  namespaced checkpoint state and prefixed metrics, not new outer files.
- A lifecycle may publish `state=complete` only when its completed fold IDs
  exactly match the selected manifest IDs and the shared artifact gate passes.
  The gate must fail closed on empty required files, inconsistent
  manifest/progress/summary/fold identities, malformed or incomplete epoch
  rows, missing canonical backtest ZIP members, and invalid plot signatures.
  Keep this completion check structural and lightweight: do not import models,
  execute checkpoint payloads, or decompress full-universe backtest arrays.
  On failure, persist the same progress envelope with `state=failed`.
- Market configs default to `training.multi_gpu_strategy: auto`: use the
  canonical single-device executor with one visible GPU and automatically
  relaunch torchrun/DDP with two or more visible GPUs. GPU visibility and
  assignment belong to `scripts/manage_gpu_jobs.py`; `tw_parallel` means
  within-fold DDP and should remain semantically aligned with `tw.yaml`.
