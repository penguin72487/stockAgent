# Model choice and output contracts

## Open research

A reproduction preserves the named config, data, horizon, initial capital,
precision and action ABI. Existing defaults still resolve through the config
loader. For a new research question, choose a falsifiable policy class.
A zero position, finite decision rule, optimizer or learned representation
is admissible under the same point-in-time information and account rules.
Neither a historical control nor a particular neural architecture is
a prerequisite. Report the simplest supported candidate and the uncertainty
of any claimed improvement. Never tune on a final period or its aggregate.

Record costs, candidate budget, stopping rule, splits and the tie-break before
using results. Include an information-removal control and a matched comparison
for each mechanism credited with an improvement. Distinguish bits or state
size from measured training time. A short run cannot establish minimality.

## Current Baseline Precision Recommendation

The prior GPU reference uses BF16 AMP. Preserve FP32 parameters and stable
financial reductions unless a separately versioned precision experiment
establishes appropriate tolerances. Autocast the selected forward/loss path.
`_resolve_amp_dtype("bf16")` resolves to `torch.bfloat16`. GradScaler is for
enabled FP16 AMP only. Use dtype-safe finite mask sentinels. A new precision
or runtime needs its own numerical and workflow evidence.

## Current Main Model Recommendation

### Default Training Baseline And Immediate Fold Reports

Reproduction references for the historical OFAT and its Taiwan stock variant
are `configs/markets/tw_day_trade_daily_multi_basis_projection_l1_tplus2_close_capital10m.yaml`
and `artifacts/ablations/tw_day_trade_daily_multi_basis_projection_l1_tplus2_close_commission20_panel_history_v3_ofat_capital10m/baseline`.
Their multi-basis input, 10M TWD, panel history, BF16/DDP, 1,000 epochs and
`financial_transformer` are scoped to that recipe. Resolve live defaults
from the effective config. Preserve train/eval/inference output compatibility.

For the 2026-10-03 futures-margin handoff, the user requires a rendered loss
plot after every epoch: `record_epoch_curve: true`, `curve_plot_interval: 1`,
`defer_epoch_curve_plot_until_end: false`, and `curve_plot_async: false`.
Reuse the canonical plotter and include `plot_epoch_curves.py` in the exact
source/wheel release. Preserve this output policy when optimizing speed;
JSONL rows alone do not prove that images were rendered.

For the single-target Taiwan stock learned-cash deployment, the selected policy is
`portfolio_output_mode: learned_cash` with
`center_long_short_logits: false`, as pinned by
`configs/deployments/tw_day_trade_last_last_only_training_vastai1t.yaml`.
This mode uses a zero-initialized contextual cash gate to scale a signed
unit-L1 stock direction, so the model—not failed fills, whole-lot rounding, or
volume capacity—chooses long gross, short gross, net exposure, total gross, and
cash. Candidate count and arbitrary stock-logit scale therefore cannot force
gross to one. Do not substitute legacy `cash_l1`: its one cash score still
competes against an unscaled sum over S stocks. Preserve old projection/cash-L1
code and configs for exact historical artifact replay. Independent research can compare action ABIs with a distinct identity and validation. Product-specific models
whose validated action ABI still requires projection-L1 are not silently
migrated by this stock-policy rule.

For the full-stock-context nearby stock-futures minute reproduction, use
`configs/markets/tw_stock_futures_day_trade_0845_minute.yaml`.
It inherits the common 1000-epoch/BF16/walk-forward standard and all 98
prior-completed stock features. The 08:45 daily decision excludes the 09:00
cash-stock opening gap; the 08:46 right-labelled futures bar owns entry.
At 13:20 place a passive limit, replace it at 13:24 with market exits through
the 13:30 deadline. Preserve whole contracts, per-minute capacity, futures
costs, causal candidate masks, and residual cash. In this strict v1 config,
missing minute history must fail closed, never substitute a daily OPEN/CLOSE label. Earlier 08:45 daily
v1/v2, 09:00 sidecar v3, and 09:00 daily proxy v4/v5 remain incompatible
reproducibility controls. See `docs/tw_stock_futures_day_trade_minute.md`.

The historical 2026-09-07 experiment used
`configs/markets/tw_stock_futures_day_trade_0845_historical.yaml`: contract v2
uses official same-physical-contract daily OPEN/CLOSE for unavailable early
minutes strictly before `tw_stock_futures_day_trade_daily_proxy_before`
(currently `2020-01-01`). On/after that cutoff the existing minute clock and
missing-source rejection remain mandatory. A daily CLOSE is not a proven
13:30 fill. Keep regime channels, cutoff, benchmark/terminal reporting, and
checkpoint fingerprints explicit; reuse the common trainer and integer basket.
Do not silently extend the cutoff to Shioaji's 2020-03-22 history boundary.

The user's 2026-09-08 follow-up narrows this historical experiment to Shioaji's
available period: `data.panel_start_date: 2020-03-23` (first day session) and
`walk_forward.expected_first_year: 2020`. Preserve earlier source data and the
v2 cutoff, but include no early daily-proxy rows in this experiment. Use a new
prepared-data version and artifact root; all later missing-source and physical-
identity checks still apply. This changes the requested horizon, not the
08:45/08:46/13:20/13:24/13:30 execution clock.

The user's 2026-09-09 correction replaces whole-session source quarantine with
explicit physical-contract-day quarantine. For the historical experiment only,
`tw_stock_futures_day_trade_quarantine_contract_days` excludes
`2021-06-21 / LVF:202107`; `tw_stock_futures_day_trade_quarantine_dates` is empty.
Preserve every other candidate, original candidate slots, the complete decision
and stock-feature calendars, and raw unresolved evidence. This is retrospective
source-quality scope, not a claim about historical market eligibility. Never
infer additional exclusions from gaps or failed strategy exits. Manifest,
checkpoint, reporting, and a new artifact root must bind the exact scope.

Receipt-backed one-minute KBars are sufficient where their dated physical
identity and Amount/Volume contract verify; preserve the existing --minute-root
and --kbars-only collector paths. Validate source integrity before the stock
panel or DDP. A complete receipt covers only declared dates, not the entire
configured history. Use train.py --config ... --check-data-only for coverage
and scripts/run_data_cache.sh for exact-release verification and leases.
The user's current direct train.py entry point remains authoritative.

Every completed fold must immediately refresh the cumulative root-level
walk-forward report from all contract-compatible folds completed so far. Do not
wait for the full fold suite and do not require a duplicate post-training
inference pass. The required plot set is:

- `walkforward_equity_curve.png`
- `walkforward_first_year_cumulative_returns_log10.png`
- `walkforward_first_year_cumulative_returns.png`
- `walkforward_first_year_fold_metrics.png`
- `walkforward_first_year_turnover_concentration.png`
- `walkforward_stitched_deployment_cumulative_returns_log10.png`
- `walkforward_stitched_deployment_cumulative_returns.png`
- `walkforward_stitched_deployment_fold_metrics.png`
- `walkforward_stitched_deployment_turnover_concentration.png`

For isolated-fold training, the orchestration parent must reload all completed
fold results and refresh these plots after each child succeeds; a one-fold child
must not overwrite the cumulative report with only its local fold.
