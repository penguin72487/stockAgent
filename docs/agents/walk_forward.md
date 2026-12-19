# Walk-forward and benchmark contracts

Declare the dates, label maturity, account carry, capital and benchmark.
Fit transformations on training rows only. Use inner validation for all
selection, including search budgets, seeds, checkpoints, thresholds and
architecture. Freeze the decision before confirmation. A repeatedly observed
period supports retrospective comparisons only. Never adapt to the final test.
Keep earlier causal history available as context without assigning its P&L twice.

## Intentional Walk-Forward Semantics

- Every equity or ETF benchmark is a total-return benchmark.  Daily research
  uses the source's adjusted close so cash dividends, ETF distributions,
  stock dividends, splits, and reverse splits are represented once.  Live raw
  Bid/Ask benchmarks instead multiply held units by each official ex-date
  `previous_close / reference_price` factor before executable liquidation
  costs.  Never add a separate dividend cash flow to an already adjusted
  close or adjusted-unit series.  Futures, FX, and crypto have no equity cash
  distribution; preserve their product-specific price/roll return contract.

- The `tw_index_futures_day` market comparator is not the strategy's daily
  open-to-close TX target. It is a gross, fully collateralized 1x long TX
  front-month buy-and-hold series. Preserve every monthly contract in futures
  data contract v2. When the front month changes, roll at the preceding session
  close and compute the new row from that new contract's own preceding close;
  never book the old/new calendar-spread price gap as return. Persist the fold
  roll path in `futures_benchmark_audit.npz`.
  Rank regular monthly TX contracts by delivery month. A far month's last
  print in a bounded release only establishes its price coverage. A missing
  final-day quote can otherwise move it ahead of the current month. On the
  December 2026 price extension, replay of the 3,873 earlier sessions
  preserved every close, roll and return. [Source comparison](../../artifacts/markets/tw_futures_clock_laboratory_20261209_v1/research/tx-price-input.json)
- For the TX one-contract continuously rolled margin account, record external
  margin top-ups separately from trading profit and chain returns at the
  funding boundaries. The strategy can reset for independent evaluation
  while the benchmark carries one continuous position and cash balance across
  test folds. Separate benchmark reset experiments start their own accounts
  and retain their own scope. Exact source, calendar, costs, benchmark adapter and
  report admission remain separate from the arithmetic primitive. This selected
  contract does not retroactively relabel the legacy 1x gross comparator.
  The optional `tx_one_contract_account_calendar_replay_v1` report input
  is an explicit report adapter: it requires the strategy's identical
  dated calendar and binds both account-day and decision-day returns. A fresh
  independent account is flat before its explicitly sourced first opening;
  replay of a continuous slice with leading account-only events requires an
  incoming physical state and is rejected. The adapter is not a
  source-admission receipt or a trainer integration. The opt-in
  `tx_one_contract_source_bound_replay_artifact_v1` payload in the same canonical
  benchmark module can persist the tape, independent opening, funding, marks
  and returns using the existing atomic JSON writer. Its reader requires the
  caller's separate source, execution, calendar and exact replay-input pins,
  rebuilds the account and checks every output/dtype/scope before report use.
  This persistence gate does not validate historical source interpretation,
  enable a training benchmark mode, or change existing optimizer/NPZ contracts.
  The `tx_verified_continuous_report_segment_v1` adapter derives a segment
  only after checking the whole source-pinned continuous tape. It preserves the
  incoming account's dated return and funding history, including account-only
  nodes before the first owned decision.
  The dated futures trainer accepts an independently pinned
  `tw_futures_tx_account_report_plan_v1` through
  `trading.tw_futures_tx_account_report_plan_path` and
  `trading.tw_futures_tx_account_report_plan_sha256`. The plan includes
  `decision_time`, `independent_folds` keyed by decimal fold ID, and one
  `continuous` source. Each source includes the replay `path`, `sha256`,
  and the independently supplied `TxOneContractReplayContext` as `context`.
  Data preflight checks the configured decision clock, test dates, and dated
  account calendar. Independent test metrics and curves use the reset replay.
  Stitched curves and owned deployment segments use the continuous account
  from the first scheduled fold and include the original funding table.
  The report plan SHA identifies the comparison in artifact contracts.
  Use a compatible artifact root when selecting new report semantics.
  The `tw_futures_tx_continuous_initial_margin_report_plan_v1` uses one
  source with `fold_windows` decision offsets for both independent strategy
  tests and stitched deployment. Start with one physical TX contract and its
  effective initial margin. Keep gains in the account and top up the shortfall
  to one contract's full initial margin at dated research booking events.
  At expiry hold only the replacement exposure and reserve one margin during
  the modeled transition. Pay the configured order fee on entry and again at
  final cash settlement, and apply tax using each event's date. Hold through
  holidays and book variation at the next published daily mark. Account-only
  alignment rows carry the position, with zero cash movements. The timing of
  mark posting and reserve release is a research assumption.
  The report-only `scripts/refresh_equity_calendar_report.py` accepts an
  independently SHA-pinned strategy account context plus a separately pinned
  TX replay and context. It replays the tape, requires identical account and
  decision calendars, and passes that same result to the daily CSV, curves,
  metrics and annual report. Its optional decision bounds select a verified
  continuous account segment. A separate reset benchmark uses its own replay.
  It writes a separate `source_bound_tx_one_contract_account_session_display_v1`
  report receipt and funding table without rewriting the source backtest or
  claiming source/clock admission. Do not derive the expected contexts from
  the archive being checked. This report entrypoint does not select a new
  training benchmark mode or complete its missing historical event sources.
  `scripts/build_tx_account_mark_reference.py --account-event-plan` prepares an
  explicit scoped replay and its separate context. It checks the event-plan
  SHA and its source pins, computes whole-TWD tax on each trade and final cash
  settlement using its Taipei date, and records traded-volume reference prices,
  funding and mark events separately. The builder reports research replay
  validation. Historical published fees, broker cutoffs and holiday valuations
  must have their own evidence before attaching a formal training benchmark.
  The separate `tw_futures_tx_flat_holiday_account_report_plan_v1` research
  plan keeps one cash account with one TX between excluded intervals. The
  last eligible morning clock before each interval closes the held contract,
  and the matching reopening clock buys one contract. Both use verified
  outright prints for the exact physical contract. The plan must match the
  same pinned exclusions as the strategy, including the absence of exposure
  on account-only dates. Fixed research fees and modeled posting order remain
  explicit. Each fold replays its own opening and top-ups, and the stitched
  reference keeps its original cash balance. Research reports label this
  comparator as flat over excluded holidays.
- The active exact TX/MTX/TMF integer audit capital is TWD 100,000,000. Keep it
  in the mode-specific checkpoint contract and use a fresh artifact root when
  changing it. Do not force a minimum one-contract trade to hide granularity;
  that would violate the model's requested risk exposure.
- The exact integer executor must apply price-dependent PnL, tax, and slippage
  arithmetic only to products with nonzero selected contract quantities.
  Missing prices on an unavailable zero-quantity product are inert; an active
  product with a non-finite open/close is a hard data error. Keep exact and
  continuous-surrogate test metrics explicitly labeled in console output so
  the surrogate cannot be mistaken for the canonical annual report.

- TW day-trade point-in-time eligibility is absent before 2014 in the verified
  public data and first becomes executable on 2014-01-06 (sell-first coverage
  begins 2014-06-30). A `tw_day_trade` experiment must not start its training
  panel in 2005 or project today's eligibility backward. The trainer's execution-
  coverage preflight must reject any train/validation split with zero executable
  round trips because its canonical loss is constant and all model gradients are
  exactly zero. The active public day-trade config therefore starts in 2014.
- A TW day-trade strategy row executes open[t] to close[t]. Its configured
  symbol benchmark is buy-and-hold over the same wall-clock session, using the
  panel's adjusted-close forward label shifted one row: close[t-1] to close[t].
  Do not replace it with a cross-sectional mean of intraday returns or use the
  unshifted close[t] to close[t+1] label. The active public benchmark is 2330.
  Label it explicitly as `2330 buy and hold (total return)`: continuous 1x
  long exposure including overnight, gross of fees/tax, with corporate actions
  included once in adjusted close. It is not a daily open/close round trip.
  Reporting metadata changes do not change a pure log-utility optimizer's ABI.

- When `walk_forward.require_future_test_year: false`, the final experimental fold
  deliberately reuses its validation window as its test window. Keep that overlap;
  label it as latest-year experimentation rather than unbiased model selection.
- Every mode uses canonical `lookback_context: panel_history`: a new split owns
  its first eligible target and may read earlier, already-observed panel rows to
  construct the causal feature window. A lookback of 32 therefore does not drop
  the first 31 target dates of every validation/test year. It never imports
  earlier returns, portfolio state, or future information.
- `split_only` remains a legacy reproduction option for historical checkpoints,
  not an active training default. Panel-slab densification and dynamic-symbol
  upper bounds must preserve the panel-history target endpoints; do not recompute
  a split-only start and silently drop the first `lookback-1` owned targets.
- Annual ownership follows the selected `year_boundary_mode`. Calendar mode
  preserves its historical boundaries. An explicit `lookback_shifted` experiment
  owns `[first observed session of Y + lookback, first observed session of Y+1
  + lookback)` using session indices from the full panel, even when lookback
  crosses into a later calendar year. Reuse that same period contract in splits,
  annual train-account resets, reports and deployment; never shift a subset
  again or fabricate a boundary beyond the observed calendar. Such results are
  not paired controls for old calendar-period metrics. See
  [TW shifted annual ablations](../tw_scale_cash_annual_fold10_selected_2026-10-08.md).
- For stitched deployment tests, the next model owns its new-year first target
  under panel history; the preceding model stops immediately before that target.
- Incremental Taiwan stock-account reports replay only the earliest available
  consecutive completed-fold interval. A pre-existing later fold remains in
  independent reset-state diagnostics but is deferred from stitched curves until
  the intervening folds complete; never jump missing sessions or insert synthetic
  flat rows to age T+2 claims. `walkforward_deployment_coverage.json` records the
  report contract, stitched and deferred fold IDs. Session gaps within a fold or
  between adjacent folds remain hard errors. This is report-only and does not
  invalidate compatible model/optimizer checkpoints.
- Daily equity plots use `observed_account_session_equity_v2`: show every
  observed account valuation, including days without trades and any actual
  account-only valuation. Do not add calendar-day as-of values. A flat line
  requires an observed unchanged equity; an open position can change value
  without a new trade. A missing date must not be represented as an inferred
  zero return. Report metadata identifies this display version; the model and
  optimizer checkpoints are unchanged.
- The stock-context TX gross-reference loader checks session coverage in both
  directions within the selected panel horizon. A TX source session absent from
  the market panel is an error: skipping it would drop a real benchmark return.
  Account-only dates remain distinct and do not imply a TX trade. The corresponding
  `futures_benchmark_audit.npz` uses schema 2 and records this calendar check;
  matching dates do not by themselves prove an authoritative complete calendar.
- Derive stitched deployment prefix ownership from the authoritative
  `CrossSectionalDataset.valid_indices` of the full fold test. Do not recompute
  mode-specific row eligibility inside the report helper: in particular, the
  crypto dataset removes a globally unfinished trailing research period, and
  that removed row must not reappear in deployment artifacts.
