# Portfolio, backtest and loss contracts

Use for portfolio outputs, execution clocks, fills, costs, settlement, cash, or loss accounting. Apply each rule to its named product and execution mode. Historical reproduction, paper assumptions and live executable evidence remain distinct. For the stock-futures v2-v15 experiments also consult futures_history.md.

## Portfolio Direction Intent

Preserve the selected long/short and position semantics. A model may
learn its exposure or use a specified control within the exact admissible
action set. Treat versioned proxies below as local to their named experiments.
No experiment changes broker authority or historical observations.

Guidelines:

- The active `tw_day_trade_*` live paper modes start signal generation at 09:00.
  Once the immutable signal is published, value each independently constrained
  submitted whole-lot buy/cover at the first strictly later best Ask and each
  sell/short at the first strictly later best Bid. Missing causal quotes fail
  closed; never substitute the 09:01 price, last price, or an adverse `+1 tick`.
  Historical replay/backfill is a separate counterfactual contract: the
  official 09:00 session open is the model input and whole-lot sizing price,
  while the paper transaction is recorded at 09:01 from that completed
  right-labelled minute. Prefer `Amount / volume_shares`; when no usable tick or
  VWAP exists, use the same source-published 09:01 KBar `Close`. Missing ticks
  alone must not create a no-fill. An entirely missing/invalid 09:01 bar
  remains a visible **09:01** price gap; never substitute the 09:00 open, a carried last
  price, Bid/Ask, or an adverse tick. The still-unfilled opening target may
  first enter at a later completed minute only when that minute independently
  supplies a valid price and enough observed volume under the original
  whole-lot participation limit. Record that actual simulated minute (for
  example 09:03), not 09:01, and keep the 09:00 model input and original signal
  publication clock separate. Record whether the method was
  `minute_vwap` or `minute_close`, and never relabel either as live execution,
  an exchange fill, queue acknowledgement, or guaranteed real fill.

- User-selected exception, 2026-11-09: an explicitly isolated and provisional
  completed-session research replay may use the pinned official daily open as
  an assumed 09:01 paper entry when the minute price or volume is unavailable.
  The first-trade time and full paper quantity remain unverified, and are
  disclosed per entry and in the public display. Keep real zero-volume/no-print
  evidence, eligibility, price bands, strict TP/SL guard, lot and NAV checks;
  prefer an observed positive-volume 09:01 price. This does not change the live
  execution policy, manufacture a historical quote, or authorize publication
  or promotion without the existing independent accounting and cutover gates.

- The active dual-RTX-5090 `tw_minute` long/short contract copies the ordinary
  TW day-trade trading rules and changes only decision frequency: L1 gross
  exposure `1.0` directly from raw signed scores (no de-meaning),
  `max_volume_participation: 0.5`, normal fees/tax, zero extra slippage, and no
  outside-cash, per-order-notional, or per-name ceiling.
  Exact-session short eligibility and prior-session official short capacity
  remain correctness constraints, not stress-test overlays.

- Apply eligibility, volume, turnover, demonstrated depth, legal-price, and
  whole-lot constraints independently to each day-trade symbol.  Retain every
  remaining executable quantity exactly as constrained; do not rebalance,
  scale, prune, or fail the portfolio flat to preserve a requested aggregate
  long/short ratio.  Continuous training/backtest, the exact integer oracle,
  minute execution, and live paper execution must use this same independent
  per-symbol contract.

- TW day-trade paper entry admission (user correction, 2026-10-22) uses
  `strict_inside_original_take_profit_stop_loss_v1`. Resolve the original
  TP/SL before filling: long requires `SL < Ask < TP`, short requires
  `TP < Bid < SL`. Equality or crossing either boundary rejects additions;
  missing/inverted brackets fail closed. Apply the same predicate to initial
  entries, restored/unsized targets, remaining-order retries and newly built
  counterfactual replays (using their declared execution price). Never move a
  bracket to admit the price. Cancel only the remaining addition, not existing
  inventory or reduction/stop/closing orders. Retain the model row and explicit
  reason. Version new paper fills/receipts; do not relabel old fills, retrain a
  checkpoint or rewrite/promote history implicitly. See
  [the scoped repair and adoption boundary](../tw_day_trade_entry_price_guard_2026-10-22.md).

- Day-trade historical minute-curve repair is local-first. Search the ordered
  receipt-backed one-minute KBar chunks, materialized `trade_date` research
  partitions, and retained local minute cache before starting any Shioaji
  request. Delegate only unresolved `symbol + session_date` gaps to the
  canonical `download_shioaji_tw_minute_kbars.py` collector, and receipt both
  pre-fetch and post-fetch source coverage. Never re-download a locally covered
  pair or substitute an interpolated/fabricated price.

- For the explicitly selected `progressive_open_reference_rebalance_v1` paper
  policy, a new signal is an immutable decision, not a replacement fill. Use the
  frozen session sizing NAV and reconcile each signed target against current
  signed inventory, not cumulative acquired shares. Close FIFO before opening
  the opposite side; retain original acquisition IDs, weights, prices, fees,
  TP/SL and closed cohorts, with latest targets in separate fields. A missing
  sizing open is an unknown target, never a zero-liquidation instruction. Stops
  and the 13:20 exit window override pending additions. Carrying a prior real
  trade into a model input cannot create an executable quote. Preserve the
  selected strict/margin-carry policy; progressive updates do not silently
  replace that independent contract or turn a late 09:01 replay into live fills.
  See [the candidate and acceptance evidence](../tw_opening_latency_stages_2026-10-14.md#逐版訊號與已成交庫存再平衡候選2026-10-24).

- Training versus live implementation (user clarification, 2026-11-04): the
  selected checkpoint was trained under its daily, once-per-session decision
  contract. Use that **same model, checkpoint, feature semantics and economic
  rules** in the paper service; do not replace it with a separately trained
  intraday model. The user selected progressive revisions as a practical
  execution adaptation because genuine opening references arrive at different
  times: rerun that same model when its admissible opening input improves and
  reconcile already-filled paper positions to the resulting target. This is
  an inference/execution policy change, not a claim that training used multiple
  intraday decisions. Retain input provenance, model/config fingerprints,
  publication and execution clocks, every revision and actual prior fills.
  The progressive paper trajectory and the original once-daily research
  backtest can differ in prices, turnover, costs and return and must be reported
  separately. Earlier missing revisions must never be invented or backdated.

- A source-pinned completed-minute replay must not be rejected for lacking a
  live Shioaji L1 `book_exchange_at`. Keep the live causal predicate unchanged;
  admit historical entry/exit quotes only within the explicit replay contract,
  exact minute clock, observed OHLC and shared volume budget. For an original
  signal that never filled, `repair_tw_day_trade_flat_opening.py
  --preserve-original-signal` can append a private, verified completed-session
  repair without promoting/replacing the ledger or changing other modes.
  Retain the original signal clock/weights and real repair time. Its committed
  read model supersedes only the named failed attempt, not the audit journal.
  Independently verify journal-prefix SHA, source pins, fills, 270 marks and
  redacted public DTO economics with `verify_tw_day_trade_scoped_repair.py`.
  After apply, an official collector can refresh its dated raw alias. Keep
  pre-apply SHA gates strict; post-apply verification may accept only declared
  eligibility aliases whose complete dated security/rule values match the
  still-byte-pinned private normalized snapshot. Record both raw hashes and
  never claim the refreshed raw bytes stayed unchanged.
  Evidence: `artifacts/operations/tw_factorized_replay_20261014/acceptance.json`.

- An explicitly authorized missing-session progressive replay uses the scoped
  repair owner's `plan-published-revisions` and `--published-revisions`, not a
  single last-signal opening reconstruction. Pin every original publication,
  including restarted roots. Retain superseded decisions without inventing
  fills. The first 09:01 cohort is an explicit opening counterfactual; later
  target changes may consume only a full minute beginning after their
  conservative publication bound. Keep original roots/clocks/weights separate
  from the repair lineage. The engine's offline-only opt-in requires the named
  plan contract and matching digest; it does not weaken live quote admission.
  Before append, reconcile every cohort's shares, original TP/SL, net fees/PnL,
  shared minute volume and exactly 270 source-backed marks. Keep the live
  journals and unrelated modes unchanged. See the 10/29 report's scoped replay
  acceptance for the actual source gaps and deployment boundary.

- For the 2026-11-04 missing-session repair only, the user explicitly approved
  publishing a **provisional, possibly incomplete** source-backed replay.
  Unknown minute gaps do not prove zero trading and cannot create a fill; a
  prior observed price may be carried for valuation only, with the carried
  minutes and provisional state exposed and independently auditable. Every
  fill, including a terminal settlement, needs a positive-volume observation
  at its claimed minute; the daily close alone does not establish a 13:30
  print. The 13:33 source-labelled event keeps its own clock and is paper only.
  Keep the strict source gate as the default for all other repairs. Reconcile
  against an independent source when available, preserve the original journals,
  and report `verified_with_data_gaps` rather than verified complete.

- For the 2026-10-30 repair only, the user additionally approved provisional
  Factorized, Multi-Basis and Unit MGDA replays with explicitly disclosed
  unknown held minutes. Missing observations are not zero-volume evidence and
  cannot create trades. For Unit MGDA 2235 only, the user approved a non-execution book
  settlement using the pinned last observed trade at 11:37:57.688508 and
  NT$30.6, subject to source, accounting and remaining replay acceptance.
  Preserve that observation's actual time; label the 13:30 bookkeeping event
  as an assumption, not a simulated, exchange or broker fill, and retain any
  actual partial exits. No other date, mode or symbol receives this settlement
  exception. Preserve the original ledger and mark affected results provisional.

- Every day-trade ledger replay/backfill must rebuild and validate one-minute
  curves before promotion. Each completed session and active paper mode must
  contain exactly 270 right-labelled points from 09:01 through 13:30; a daily
  endpoint-only curve or a stale `minute_curve_receipt.json` is not promotable.
  A still-open current session may be deferred, but the weekday post-close
  minute-curve maintenance event must finalize it once the historical source is
  available. Preserve accepted entry/exit fills and the 13:30 ledger endpoint.
  Historical 09:01 marks must value held quantities at the completed 09:01
  source Close with the same net-liquidation fee accounting as later minutes,
  not merely preserve an entry-fee-only mark and delay its price change to
  09:02. Revaluation requires an explicit receipt and unchanged fill hash;
  missing 09:01 source prices fail closed. Disclose carried last trades and
  never use linear interpolation. The dashboard's full-minute mode must retain
  every available minute, including multi-month selections, and rebase each
  series at its first selected valid mark without modifying absolute equity.

- The live stock scheduler owns a separate wall-clock cash observation even
  when the mode never admitted today's execution decision. Only a durable,
  reconciled paper account with a matching flat terminal NAV, no working
  orders or unresolved cash/commit evidence can emit
  `observed_paper_cash_waiting_execution_v1`. Preserve the actual observation
  timestamp and original execution session. The cash point is never an
  accepted entry/close execution endpoint and cannot suppress a verified
  same-session replay or manufacture minutes missed during downtime.

- The automated retained-fill valuation repair is a separate append-only
  mark delta. Reconcile the filled shares, fees, realized PnL and accepted
  13:30 balance first; independently reconstruct the same 270-point read
  model from the pinned local source. Retain the original fills, orders,
  original mark prefix and account economics. Last observed prices may
  support valuation only; disclose carried prices and the real recovery
  time, never claim that an absent trade occurred or was proven nonexistent.

- `proven_recorded_paper_cash_session_valuation_v1` recovers **valuations only**
  for a wholly absent, completed interior paper session. The complete retained
  fill book must prove zero inventory and unchanged cash, the adjacent accepted
  close/open must reconcile, and no order, fill or account event may fall in
  the gap by either declared session or original local clock. Corporate,
  financing and research adjustments are not inferred. Preserve original
  journals and a hashed marks before-image; independently recompute the proof
  before canonical additive promotion. The 270 constant cash valuations are
  not interpolated market prices, proof of market zero volume, recreated
  signals or successful execution. Keep the real reconstruction time separate
  from the historical valuation coordinate. A separately accepted new mode's
  minute values must remain exact during retained-account revaluation; never
  apply another mode's fee or research-cost ABI to it. Evidence and limitations
  are in the [200 萬 candidate report](../tw_day_trade_unit_mgda_2m_candidate_2026-11-04.md).

- User-selected successor valuation-only exception, 2026-11-10: for explicitly
  enumerated retained-mode 09:01 gaps in the 2026/01/02–11/09 additive candidate,
  use a valid 09:01 completed bar first; otherwise the earliest positive-volume
  completed bar available in the verified same-day sources. Keep the bar's real
  right-labelled timestamp, source receipt and SHA. If later than 09:01, this is
  an explicitly retrospective opening valuation assumption containing later
  information, not a price known/executable at 09:01 or a new/backdated fill.
  Preserve original executions, endpoint record clocks, ordinary fees, accepted
  13:30 balances and later-minute causal valuation. No observed same-day bar or
  conflicting earliest-source prices still fail closed. Bind
  `user_authorized_missing_0901_later_first_bar_valuation_v1` and explicit
  `--provisional-opening-first-bar-valuation MARKET:DATE:SYMBOL` targets through
  plan, isolated curve recovery and independent native-source readback; disclose
  actual source clocks and the noncausal assumption on the public dashboard.
  This supersedes cost references for the current selected repair, without
  altering live execution or the separate new-mode historical-entry contract.

- Earlier valuation-only exception, 2026-11-10: retained
  `tw_day_trade_100m`, session 2026-11-02, symbols 4767/5251/8488 may use their
  immutable remaining entry cost for the existing 09:01 valuation bucket.
  This is not a missing market observation, executable quote, new fill or
  authority to backdate a later entry. Preserve the accepted endpoint's actual
  record clock, original execution journals and normal net-liquidation fees.
  Admit only explicit `--provisional-opening-cost-valuation MARKET:DATE:SYMBOL`
  targets in isolated canonical additive curve recovery; independently
  recompute their cohort shares/cost/clock from retained fills. Missing prices
  elsewhere still fail closed. Disclose the cost assumption and source gap in
  both the minute receipt and public warnings; do not label the opening prices
  fully sourced or reuse this acceptance as a complete-price proof. This does
  not extend the separate new-mode replay entry exception or change any live
  execution policy.

- TW day-trade discipline (user correction, 2026-09-10): same-day liquidation
  is mandatory whenever executable evidence permits it. The staged live
  `day_trade_strict_intraday` contract keeps unfilled entry targets working,
  latches triggered stops, and observes actual closing auction prints through
  the 13:33 delayed auction (bounded receipt deadline 13:35). Missing quotes,
  ordinary capacity exhaustion, and program errors are unresolved exits, not
  authorization for general margin carry. Only evidenced adverse limit-lock
  with zero counterparty depth can be an exceptional paper carry; it remains
  critical and reduction-only at the next opportunity, never a new model's
  retained inventory or proof of broker financing approval. Do not retrofit
  today's failed fills or change old replay/training semantics silently.
  See `docs/DAY_TRADE_INTRADAY_DISCIPLINE_2026-09-10.md` for activation status.

- Dashboard strategy names come from the active mode descriptor (`label`), not
  the stable ledger `market` key. Use the shared TW presentation and detail
  components; never hard-code model aliases in individual tables or rename
  persisted IDs to fix display text. Stock-futures badges are read-only current
  TAIFEX catalog membership with an observed date, not point-in-time signal
  eligibility, liquidity, or permission to trade. Missing, invalid, or expired
  catalog evidence is unknown, never false. Keep this enrichment out of model
  inputs and execution, and never call a broker/network API per displayed row.
  See `docs/public_dashboards_architecture.md` for component and producer gates.

- Historical low-rank long/short control: `portfolio_mode: long_short`.
- Keep `trading.long_only: false` when the model is intended to do long/short.
- For legacy forced-L1/logits controls, portfolio direction and sizing use raw score direction followed by L1 normalization. This does not override the learned-cash stock policy or a product-specific action ABI:
  - `trading.portfolio_activation: identity`
  - `trading.min_trade_weight: 0.0`
  - no activation transform and no minimum-weight threshold suppression unless a config explicitly opts in
  Supported optional activations are `identity`/`none`, `softsign`, `tanh`, `isru`, `erf`, `atan`, and `gd`/`gudermannian`.
- For the active `transformer_base_portfolio` convergence baseline, keep trainable model output decoupled from trading post-processing:
  - `transformer_base_portfolio.portfolio_output_mode: logits`
  - `training.loss_portfolio_activation: identity`
  - `trading.portfolio_activation` remains an optional backtest/inference post-processing knob, so activations such as `gd`, `tanh`, or `isru` can be swept without retraining, but the default is no transform.
- Do not use dual-branch softmax as the active long/short position calculator. Legacy `dual_branch_softmax` / `masked_softmax` names are now compatibility wrappers around configured activation + L1 portfolio normalization.
- If changing `trading.long_only`, understand that it affects loss/backtest interpretation, not just the model head.
- Keep model output mode, loss assumptions, backtest assumptions, and report wording aligned. If they disagree, flag it explicitly.
- `trading.reporting_leverage` is a reporting/post-processing multiplier only.
  Canonical training, validation/test metrics, and integer-share execution keep
  the model's unscaled base exposure: `1.0` for forced-normalization modes and
  at most `1.0` for explicit L1-ball residual-cash modes. The multiplier
  produces separate `leverage_*` plots with turnover and fees recomputed from
  scaled weights. It remains part of the checkpoint configuration fingerprint
  so resumed reporting is reproducible.
- Rank-only loss can over-concentrate positions. If using rank objectives, keep turnover/concentration/backtest regularization in mind.
- If the user switches back to only-long behavior, change both the model direction mode and the loss/backtest direction assumptions deliberately and report the change.

## Crypto perpetual accounting

- Crypto ledger contract v5 denominates volume limits in initial reference
  capital and divides by carried live NAV. Preserve FP64 equity scale across
  train/eval chunks, tensor-to-NumPy conversion and all backtest artifacts.
  Gross-risk reduction orders remain subject to side permissions and capacity;
  a blocked carried breach cannot manufacture a fill or admit new expansion.
- A missing future price/funding label is not a dated delisting event. Never
  use it to force an exit at the preceding mark. Unknown nonzero held valuation
  raises `CryptoPerpetualDataError` before loss/backward, coordinated across
  DDP ranks; only economic insolvency is an absorbing account default.
  New crypto accounting requires a fresh optimizer root. Preserve old artifacts
  and distinguish overlapping latest-year experiments from held-out folds.
  In crypto contract v5, `force_exit_mask` means a dated announcement's zero-
  target request, not unlimited exchange settlement. Preserve the current
  inventory until real side permissions/capacity permit a fill; missing held
  valuations still fail closed. Date-only announcements become policy-known
  no earlier than the following UTC day.
  See `docs/bybit_v4_training_audit.md` for measured v4 evidence and
  `docs/bybit_source_repairs.md` for the ICX funding repair, HFT/VINE announced
  exit policy, hash-verified local derived view, and fresh v6 training root.
  This view reuses unchanged source files and is not a publisher or producer.
- Crypto continuous capacity must retain the true local signed-clamp derivative
  at zero order delta when capacity and permissions allow trading. A collapsed
  zero-capacity/forbidden interval has zero derivative; do not use sign/abs
  clipping that kills a valid cash-entry gradient. Backward contract 1 is a
  training-only fingerprint change, while forward account contract remains 5.
  Single-active-name learned_cash unit-L1 direction has zero score derivative;
  preserve it for replay and use an explicitly separate output-mode candidate
  when changing this behavior. See `docs/bybit_v6_training_audit.md` for the
  all-fold audit and the user-requested 00:00 zero-latency v7 research contract.
  Clock changes require actual 1m/funding rematerialization, not relabeling a
  00:05 table; source/public data and prior artifacts remain untouched.
- The user's v8 Bybit follow-up authorizes
  `trading.crypto_announced_exit_unlimited_volume: true`. Only a dated
  announcement's zero-target reduction may waive the ordinary volume cap;
  side permissions, real execution-price evidence, turnover limits, ordinary
  buy/sell fees, padding/default state and missing-held-valuation failures stay
  unchanged. It cannot open or reverse inventory or use future NaNs as events.
  This is a research fill assumption, not exchange delisting settlement.
  Opt-in crypto forward contract 6 uses a fresh optimizer/artifact root and
  reuses v7's source and panel cache without duplication; disabled configs keep
  contract 5 and their old fingerprints. See `docs/bybit_v8_announced_exit.md`.
  The user's subsequent correction sets ordinary v8 participation to
  `max_volume_participation: 0.5` of prior completed daily USDT turnover, not
  the legacy 1%. Keep this explicit in v8; preserve v7's replay contract and
  reject optimizer resumes across participation values. Announcement exits
  remain the only volume-exempt reductions.

## Canonical Tensor Backtest And Loss

### Full-stock-context single-stock-futures day trade

- `tw_stock_futures_day_trade_0845_minute` is the current daily-decision baseline:
  prior-completed stock features at 08:45, first completed 08:46 futures minute
  execution, 13:20 passive limit, 13:24 market replacement, final 13:30 deadline.
  A 13:24 order change first consumes the 13:25 right-labelled bar. The minute
  tape is executor-only; capacity is per physical contract and per minute.
  Residual contracts remain explicit execution failures, never stock margin
  conversions or fabricated 13:45/daily-close fills. Source coverage, hashes,
  whole quantities, costs, and clock belong to the checkpoint contract.
- Its explicit historical v2 variant appends daily-regime/open/close/capacity
  channels to the unchanged v1 event tape. Early daily capacity uses prior
  session volume; post-cutoff capacity and unfilled-exit failure use actual
  minute facts. Missing post-cutoff sources must not become zero-return days.
- The legacy `tw_stock_futures_day_trade_0900` research control keeps the
  complete ordered Taiwan cash-stock feature panel and may use data complete
  through `t-1` plus the dedicated observed
  `log(OPEN[t] / CLOSE[t-1])` channel at 09:00. No session-`t` high, low, close,
  full-session volume, futures return, or post-09:00 execution result may enter
  the model input. `tw_stock_futures_day_trade` remains the legacy 08:45
  OPEN-to-CLOSE control and must keep the current stock OPEN gap disabled.
- Map at most one nearby single-stock future to each `date + underlying` using
  source `tenor_rank=1`, preceding-session contract existence, nearest tenor,
  then preceding-session volume/open interest and stable product codes.  Never
  use session-t volume or return to choose the product.
- Apply the causally known futures mask before portfolio normalization.  Apply
  current observed entry/CLOSE/positive-volume execution gates afterwards and
  set each failed request to zero independently; never redistribute its unused
  weight or capacity to another name. A stock without a known future has zero
  effective output and cannot trade. The 09:00 mode must not use the execution
  mask in its policy normalization or model inputs.
- The legacy 09:00 research ledger
  computes the selected physical future's immutable TAIFEX day-session
  OPEN-to-CLOSE return. The OPEN is stamped 08:45 and precedes the 09:00 model
  decision, so this is a counterfactual label, not a causally executable fill
  or live-performance claim. Daily OPEN/CLOSE/positive-volume evidence still
  fails closed independently per contract. The receipt-backed first public
  trade strictly after 09:00 remains an opt-in sidecar source, not the default.
- The canonical continuous ledger uses two fixed per-contract commissions,
  date-versioned per-side futures transaction tax rounded to whole TWD, and a
  capacity ceiling based on the selected contract's completed preceding-
  session volume valued at the actual declared entry price. Cash-stock fees,
  price limits, and short inventory do not govern this futures execution path.
- The dated all-TWD carrying study can opt into
  `sinopac_network_order_by_product_v1` for integer commissions. Use the official
  product family even when a corporate adjustment changes its multiplier or
  the source has a generic fee label. Each filled contract side and each cash
  delivery use that product's configured network fee. The statutory amount is
  rounded on the dated trade or settlement base before it is added. A legal
  inventory transfer has no fill fee. The screenshot omits the two retired
  interest-rate products, which retain the explicit NT$40 study assumption.
  The fee contract and amount groups are checkpoint inputs. The corresponding
  TX account report uses NT$60 per ordinary side and cash delivery, with
  external margin deposits excluded from trading returns.
- The 09:00 model and its 08:45 minute successor use raw long/short scores with no cross-sectional
  de-meaning, divides by the active causal-futures count, and projects onto the
  unit L1 ball. Therefore gross exposure is learned in `[0,1]` and residual
  capital may remain cash; do not add top-K, fixed long/short ratios, an outside-
  cash heuristic, or forced full investment. Current execution failures remain
  unfilled and their unused risk is not redistributed.
- The legacy 09:00 entry/return source is the immutable aligned daily table
  `data_tw_futures/taifex_portfolio_daily_v4/continuous_daily.parquet` with
  `tw_stock_futures_day_trade_0900_entry_source: daily_session_open_proxy`.
  `post_0900_trade_sidecar` may opt into
  `data_tw_futures/taifex_stock_futures_0900_v1/entry_0900.parquet` only when
  its complete manifest and source hashes exist. A new source, mapping rule,
  capital, fee, tax, feature timing, exposure transform, or accounting basis
  requires a new artifact root and must not resume incompatible checkpoints.

The project goal is to keep train, validation, test, and inference return logic consistent and tensor-friendly.

Rules:

- `tw_cash` is now a two-auction carrying contract: model actions have shape
  `[T,2,S]` in `[OPEN,CLOSE]` order and each channel is a signed post-event
  target. Both auctions share one daily volume/turnover/borrow-capacity budget,
  their gross fees are charged separately, and their cash flows are netted into
  exactly one T+2 claim after the close.
- `tw_overnight` is a strict one-session cohort contract with actions
  `[T,3,S]`: resolved exit-at-open fraction, signed open entry, and signed close
  entry. New entries cannot exit on their entry date; the prior cohort must be
  completely closed by the next close or the account enters absorbing default.
  Same-direction rollover is still an explicit gross exit plus re-entry. The
  raw model head parameterizes one signed daily entry direction plus a
  differentiable OPEN/CLOSE timing split; the resolved entry channels must
  therefore have the same sign per symbol. Never net opposing same-day entry
  directions, because that would silently create a day trade.
- Both carrying-mode heads use completed daily features through `t-1` plus the
  dedicated final-row `log(open[t] / close[t-1])` channel. This is the user's
  explicit observed-open contract, matching the existing open-aware day-trade
  approximation. No session-`t` high/low/close/full-day-volume field may enter
  either head; quote availability, limits, fill masks, and close[t] remain
  executor-only. Opening short eligibility has its own
  `can_short_open_open_mask` and must never be inferred from a closing mask.
- Phase-action preparation must mask non-tradable symbols before activation/L1
  allocation, and model plus simulator normalization must share the same
  `PORTFOLIO_L1_EPS`. For P3, OPEN/CLOSE entry allocations share one direction;
  the model adapter fail-closes an impossible opposite-sign pair to zero and
  the direct ledger APIs reject it.
- The user's 2026-09-09 fixed 13:25 overnight research follow-up explicitly
  authorizes `data.overnight_1325_missing_price_policy: same_session_close`.
  Prefer a verified 13:25 price; when it is absent, use that same session's
  finite official daily close as the decision-price proxy. Preserve 23 prior
  daily features, the close-entry/next-open exit clock, and the full requested
  history. Record a per-symbol/session fallback mask, counts, and the
  same-close look-ahead caveat in the prepared data/checkpoint/report contract.
  Missing both prices remains unavailable; corrupt hashes/receipts/clocks
  remain errors. Use the v2 close-fallback artifact root and never resume v1
  checkpoints. This research exception does not authorize fabricated live
  quotes/fills or change the strict default (`reject`).
- Apply permissions, volume, turnover, and borrow capacity to the requested
  signed endpoint before splitting it into buy/sell/short-cover/short-open
  legs. A cross-zero transition must first reduce the existing side; blocked
  reductions cannot be bypassed by opening the opposite side. Phase volume and
  short-capacity inputs are prior-close-valued share equivalents and are
  revalued at each auction; a disabled short-capacity ceiling is represented
  by positive infinity and must remain infinity-safe.
- Public phase turnover and executed-leg weights use the day's opening NAV as
  their common audit denominator. Execution histories are recorded after the
  auction but before cash-dividend entitlement; recurrent `final_weights` and
  `final_due_weights` use the post-entitlement closing NAV.
- Voluntary short-cover funding must use actual account-wide maintenance
  release. Affordability along a producer-first cover ray can be non-monotone:
  a small cover may be unaffordable while a larger cover unlocks collateral.
  The continuous hot path therefore evaluates the finite analytic breakpoints
  and affine roots and takes the global maximum feasible point in O(S); never
  replace it with a prefix bisection. The integer oracle must examine exact
  rational lot endpoints in descending order, including minimum commissions
  and rounding. Mandatory covers bypass voluntary funding and may create a
  later absorbing T+2 default.
- The P2/P3 dual-session CUDA executor keeps the eager ledger as its semantic
  oracle and processes fixed 32-session blocks by reusing one
  `fullgraph=True, dynamic=False` daily kernel with CUDA graphs disabled.
  Recurrent cash, T+2 queues, due cohorts, collateral, alive state, and
  autograd remain connected across all 32 calls. Batches shorter than 32 rows
  reuse the same daily compiled kernel, including the batch-16 overnight
  baseline; they must pass the strict compiled-loss probe without changing
  optimizer cadence. Only a non-aligned tail after a complete block is
  eager. Do not replace this with a fully unrolled 32-day FX graph: its
  Inductor scheduling/codegen cost is pathological, while measured two-day and
  four-day kernels were slower or much more expensive to compile.
- Phase modes currently fail closed for scalar rank/direction auxiliary losses,
  `activation_l1` with the shared consumer/model activation field,
  per-fold explainability, and the single-target live signal preview. Do not
  flatten `[B,P,S]` into `[B,S]`; P3 due-exit fractions are not signed exposure.
- On the measured RTX 5070 Ti at `T=32, S=2735` (median of seven steady
  repetitions), P2 cash forward was `57.54ms` versus `1302.96ms` eager and
  forward+backward was `160.05ms` versus `2826.10ms` eager. P3 overnight
  forward was `54.73ms` versus `1940.13ms` eager and forward+backward was
  `192.64ms` versus `4062.07ms` eager. Maximum action-gradient differences
  were `5.37e-7` and `4.85e-7`; every run used one unique graph with zero graph
  breaks and fallbacks.
- Do not fork separate train/inference return formulas.
- Prefer the canonical tensor backtest in `stockagent/backtest/simulator.py` and loss integration in `stockagent/training/loss.py`.
- Keep computations GPU/tensor-friendly where possible.
- The active loss preference is `log_utility`: maximize annualized mean net log return from canonical `run_backtest_torch` outputs.
- `log_utility` must use fee-adjusted `backtest.strategy_returns`, after `buy_fee_rate` and `sell_fee_rate` have been applied.
- Do not move portfolio state to CPU between batches/chunks.
- Cross-batch/chunk portfolio state should be detached and cloned on GPU:
  - `t.detach().clone(memory_format=torch.contiguous_format)`
- `initial_weights` is trading state, not a gradient path across batches.
- Cross-period state is the previous executed portfolio after mark-to-market
  drift, not the previous target weights. Price moves and paid fees change the
  weights used to compute the next rebalance turnover.
- Carry both `final_weights` and scalar `final_alive` across train/eval chunks.
  Ruin is absorbing; a later model signal must not recreate capital.
- A mandatory short cover floors an executable position at zero but does not
  prohibit a same-day discretionary long. Only the cover-to-zero quantity may
  bypass voluntary turnover/volume limits.
- `CANONICAL_BACKTEST_CONTRACT_VERSION` is part of schema-4 semantic checkpoint
  compatibility. Bump it whenever return, fee, turnover, or recurrent-state
  accounting changes; old-contract weights may be used for inference but must
  not silently resume an optimizer trajectory.
- The exact all-futures account must reserve cash for blocked carried positions
  before opening new targets.  If independently rounded group targets exceed
  account equity, contract all requested exposures by one common radial scale
  and reselect whole-contract baskets; do not add top-K, long/short quotas, or
  freed-cash redistribution.  A funding default is valid only when the proven
  minimum-cash capacity-feasible basket also exceeds equity.  Fixed fees and
  reversals can make the discrete frontier non-monotone, so the search must
  retain that minimum-cash fallback and recheck the final account inequality.
- The prior-capacity candidate mask is available for receipt-bound dated
  margin carry with the previous-session entry-capacity policy. Compute it from
  the completed prior session before applying the execution-clock observations.
  It constrains requests. The signed ledger retains existing inventory,
  applies trade and settlement permissions, and reports whole-contract positions.
- A dated futures account may opt into `tw_futures_holiday_account_dates_source`
  only with the existing source-bound holiday notice loader. A 2011 or 2012
  closure crosses its calendar gate only when the reviewed notice identifies
  that exact last/reopening interval and every processing date exists as an
  account-only source day. The notice and its inputs are verified again and
  fingerprinted in the checkpoint. This establishes processing dates only:
  nonterminal valuations, cash events, margin and executions need independent
  admission. The currently available notices do not admit the 2011/2012 dates.
- `tw_futures_holiday_valuation_source` uses the original C11/CB1 and dated
  P08/PA8 loader in `stockagent/data/tw_futures_holiday_c11.py`. It must match
  every nonterminal physical contract in the selected holiday scope; a partial
  night-price tag cannot admit the account. Price decimals come from the dated
  product definition. Valuation changes run through a fresh canonical
  accounting-only preparation (`--holiday-valuation-source`), with new source
  fingerprints; training never patches marks. Calendar, final cash, historical
  layout compatibility and publication remain independent acceptance steps.
- `tw_futures_existing_source_clock_sha256` pins the reviewed strict execution
  manifest for a study using public or already entitled data. The attachment
  and checkpoint both require that digest and full execution evidence for each
  fill. For a sparse recovery, `scripts/derive_tw_futures_existing_source_clocks.py`
  updates the paired clocks from verified contract-days and receipt-backed
  window prices. Unresolved days retain zero order capacity, official carry
  accounting and their exact quarantine records. The decision calendar and the
  account-only calendar are checked separately. Use a fresh artifact root and
  pass the independent holiday, valuation and benchmark gates before training.
- The explicit `tw_futures_flat_holiday_scope_path` and SHA-256 select
  verified-terminal research eligibility. The pinned scope enumerates closed
  account dates between adjacent real decisions. In each bounded period,
  opening capacity requires an earlier listing observation, a contiguous
  physical-slot life and verified cash retirement by the last market session.
  Inventory that can transfer to another physical generation before retirement
  is ineligible. The normal whole-contract executor verifies the terminal
  event and maintains the same cash account and absorbing default. All market
  decisions remain in the panel. This opt-in establishes flat exposure over the
  missing valuations and has its own execution fingerprint and TX report plan.
- For exact futures, live account equity is the sole owner of hard denomination
  rounding.  The model may encode denomination/cost features, but a fixed-
  reference-capital model projection followed by executor rounding is forbidden
  for new contracts because it double-quantizes actions.  Preserve it only for
  legacy replay and record the projection owner in the checkpoint manifest.
- A futures funding-recovery penalty must have zero slope inside its funded
  feasible set. An everywhere-smooth softplus penalty can reverse profitable
  fee-adjusted utility gradients even with ample cash. Penalize positive
  funding excess only; retain the exact forward funding gate, absorbing ruin,
  and recovery beyond the constraint. Additional risk aversion belongs in an
  explicit objective, not an invisible backward-only cash preference. See
  `test/test_futures_solvent_funding_gradient.py` for two-sided counterexamples.
- When an exact recurrent log-utility config selects full-trajectory optimizer
  cadence, every chronological batch in one epoch must see the same parameters.
  Weight decomposable batch losses by their valid-row share, detach documented
  recurrent state at batch boundaries, then clip, update AdamW, and advance the
  step scheduler exactly once.  Any non-finite batch invalidates the complete
  trajectory; never continue with cleared partial gradients.  Epoch-zero
  pretrained validation must also reject defaults or non-positive/non-finite
  ending equity even if its ruin-clamped scalar loss is finite.  Chunked exact
  validation must retain default and default-reason histories.  A rejected
  transfer may preserve its backbone only by resetting a proven trainable final
  action head to an exactly flat cash portfolio, recording that fallback, and
  requiring later checkpoints to beat the exact zero-loss cash baseline; never
  weaken the solvency guard or accept the clamped dead-account loss.
- If compiled loss hits CUDA Graph overwritten-output errors, only fall back the loss wrapper to eager tensor loss; do not disable model `torch.compile` globally.

The user's 2026-09-30 futures policy retains unfilled day-trade exits into the
next session without an invented penalty or automatic account default. Keep
the actual signed whole contracts, daily mark-to-market, ordinary executed-side
fees/tax, and applicable overnight margin. The same distinction applies to an
unfilled margin-risk reduction: the dated-margin account v6 retains its residual
and re-evaluates the next session's margin; gradient contract v10 adds no loss
merely for an unfilled order. Non-positive economic equity remains absorbing.
Contract expiry, physical delivery, missing continuation evidence and dated
position limits are separate obligations. A flat-only minute source cannot be
silently treated as verified overnight data. The existing physical minute carry
executor owns that continuation; all-futures minute attachment still needs its
own complete physical-history evidence before admission. See
[the dated implementation report](../tw_futures_unfilled_carry_2026-09-30.md) and
[TAIFEX's day-trade margin procedure](https://www.taifex.com.tw/chinese/11/attach/111年7月25日台期結字第1110002405號.pdf).

The user's 2026-09-16 stock day-trade v7 assumption makes only the final 13:30
liquidation capacity-unbounded.  Preserve source-derived 50% capacity for entry
and the ordinary 13:20/13:24 exit path; at the terminal step, close every
remaining deliverable share at the official close by setting the reducer's
quantity to the account's exact residual, not an arbitrary large capacity.
This is reduction-only: it cannot open or reverse inventory.  Missing terminal
price, source gaps, halts, and undelivered corporate-action shares remain
fail-closed or legally locked; do not fabricate a quote or call this observed
auction liquidity.  The flag
`tw_day_trade_terminal_liquidation_unlimited_capacity` changes executed
quantities, loss and the checkpoint fingerprint, so the active v7 config uses a
fresh artifact root while the named v6 config preserves capacity-limited
residual-to-margin replay.
