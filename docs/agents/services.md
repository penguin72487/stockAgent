# Discord and TAIFEX service contracts

Use the section for the service being changed. Operational acceptance requires fresh runtime evidence; historical service observations do not establish current readiness.

## Shioaji SDK maintenance

- `scripts/maintain_shioaji_sdk.py` queries official PyPI stable releases,
  rejects yanked/pre-release/incompatible wheels, verifies SHA256 and validates
  the native Python API plus focused quote, volume, scheduling and execution
  tests in an isolated target. It never logs in or submits an order and never
  upgrades unrelated CUDA/data packages to make a candidate pass.
- Install with `source scripts/runtime_env.sh` followed by
  `run_fintech_python scripts/install_shioaji_sdk_maintenance.py`. The canonical
  timer wakes hourly at `:40` and daily at 05:30 Asia/Taipei. A scheduled
  open-market wake preserves the previous official observation in `status.json`
  and records the deferral in `schedule.json`. Validated promotion is allowed
  at 05:15–07:25 Taipei or after Saturday 05:15 and on Sunday, outside the
  US regular session. The trading control lease and rollback checks still apply.
- The same installer with `--with-us-history` enrolls the US market-data
  schedule (hourly at `:05` and at 05:00:20 Taipei). Its current
  `scripts/run_shioaji_us_history.sh` entry is an **offline policy observer**.
  Shioaji's [US market-data documentation](https://github.com/Sinotrade/Shioaji/blob/master/plugins/shioaji/skills/shioaji/references/MARKET_DATA.md)
  states the IDC test site has no US data; the current policy excludes
  production-enabled credentials. The entry starts with an empty environment
  and emits `production_route_not_authorized` before consulting any broker
  credential store, SDK, login lock, or data workspace. Do not replace that
  gate with a shared key, a simulation reply, or a guessed alternate endpoint.
  Any future reader needs a separately authorized provider route, an exact
  successful authenticated live market-data response, and independent
  publication and reading receipts for the formal commit and head. A login
  refusal alone cannot prove market-data entitlement was denied. The
  [dataset guide](../../data_us_shioaji/README.md) describes the data format.
- Native SDKs are process-local. Stop reviewed existing SDK owners before
  replacing the package, then restore only previously active services/timers.
  Coordinate with the existing paper-service control lease; an unmanaged SDK
  process defers promotion rather than being killed. Installation failures use
  the preserved exact previous wheel; a durable journal and `ExecStopPost`
  recover interrupted replacement. Preserve the original failure receipts.
- Inspect `artifacts/operations/shioaji_sdk/status.json`, candidate acceptance,
  transaction and private logs. Installed version, mapped native inode,
  successful owner restart, real login/quotes and market readiness are distinct
  proofs. Use existing source/owner receipts and preopen gates for the latter;
  offline compatibility tests never imply a broker fill or complete live data.

## Taiwan stock broker-first simulation

- The only network writer is the leased day-trade engine using its existing,
  authenticated `simulation=True` quote client. A date-scoped trial requires
  `STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE`, the pinned engine, all eight selected
  modes, a verified session and a preopen report-cache/account reconciliation.
  A restart must reconcile the originally admitted session; a new process or
  an ACK never authorizes resending a prior order. No production order is allowed.
- The installation-specific daily opt-in, `STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM`,
  allows the pinned eight-mode engine to **attempt** admission on an officially
  verified trading day on/after its authorized date (2026-12-14 here). It
  never carries forward the previous day's readiness. Fresh admission is
  08:30 ≤ Taipei time < 08:59; after the cutoff only an already sealed session
  may resume. With no valid daily opt-in the original named-date policy remains.
  Do not set this on general workers, CLI runs, a public gateway, or a real account.
- Refresh and verify the selected simulation stock account only. Shioaji's
  `list_trades()` cache spans accounts; skip only rows with a proven different
  account identity. Unknown ownership, nonflat inventory, unconfirmed orders,
  or unhealthy reports still block admission. Keep the preopen cause and clock
  in its original receipt; an intraday resume has a separate component, and a
  date without a durable preopen admission cannot be admitted after the cutoff.
- Persist the strategy intent before submitting. A `StockDeal` consumes the
  intent's shares before paper pricing is considered. At failure or cutoff only
  its remaining shares can use a proved paper result; unresolved native risk is
  still shown. Post the share, fee and P&L changes to the canonical ledger. A
  late attributable report replaces only its own paper coverage by a monetary
  adjustment; do not rewrite fill rows or backdate historical marks.
- Same-direction reductions on one symbol may overlap across modes only against
  their independently proved inventory. Same-mode overlap, opposite sides and
  unknown native sends remain fenced. Use a working-stock-report proof, canonical
  readback and the public source labels for acceptance; a flat legacy book,
  offline fixtures or a public HTTP 200 do not establish broker-first readiness.
- Original public phase receipts have different meanings: 08:00 rolls the
  display date with prior-close references, 08:30 and 08:45 are references,
  09:00 is executable. Join the original four same-document browser
  observations and the native simulation receipt via `audit_tw_broker_first_trial
  --join-opening-audit ... --opening-trial-receipt ... --include-public-phases`.
  A partial/paper target, an unposted late report, an ACK, a reload or a missing
  receipt cannot qualify broker-to-screen latency. Preserve component clocks
  even when the combined acceptance fails.

## Discord Service Reliability Contract

- Treat Discord/Gateway liveness and private artifact maintenance as separate
  health domains. A stale or failed formal-history job must remain visible as
  degraded maintenance, but it must not disconnect commands or stop the
  independent day-trade execution engine.
- Keep `pre_signal_timeout_seconds` for bounded data activation and
  `formal_history_timeout_seconds` for full fold inference. Never shorten the
  latter to the former; measure full-universe inference before changing either.
- For the selected Factorized lag-1 paper projection, preopen consumes one
  published complete-session generation: verify its original parent/config,
  full official calendar, channel/layout ABI and every member SHA. Advancing
  raw acquisition heads alone must not launch a multi-decade feature rebuild
  in the opening owner. Retain the actual source identity/publication time;
  `published_complete_session_projection_v1` does not claim the latest raw
  revisions were incorporated. Missing session/scope requests the existing
  isolated source-maintenance owner; corrupt inputs remain rejected. Full
  source generation and true affected-session incrementality are separate
  from this consumer optimization. See the [Factorized timeout evidence](../tw_opening_latency_stages_2026-10-14.md#factorized-盤前準備逾時與最新交易日預設2026-10-20).
- The Factorized source owner may reuse sealed normalized-source members only
  with identical raw receipt, selected definitions/symbols, publication context
  and normalizer/runtime identity. An unchanged source with unresolved future
  release dates must be normalized again when the official calendar extends.
  Daily/weekly sources without issuer-specific publication bounds may prune
  ready dates before wide expansion; report/revenue period floors and delayed
  filings retain their full causal context. Every normalized member remains in
  full generation SHA verification. `capacity_deferred` is not readiness and
  must not trigger repeated full preparation in the same updater loop.
- Artifact-maintenance attempts must persist a structured status receipt across
  restarts, use bounded exponential retry, suppress duplicate channel alerts,
  and become `ready` only after the requested history or signal artifact exists.
- A stale manual `/signal_now` must persist `waiting_source` keyed by target
  date/config/user before returning. It must not run a stale preview or call an
  activation command as though activation downloaded official data. The
  canonical source-event/acceptance pipeline owns downloads; after it reports
  fresh, resume one serialized inference and DM, including after a bot restart.
  Defer interactive jobs during the protected opening window.
- Closed-market TW day-trade inference has a separate completed-session gate.
  Once an official TWSE/TPEx close receipt is accepted, atomically rebuild the
  canonical stock panel and public feature table through that close and value
  manual signals from the official close. Do not require the next session's
  eligibility, MIS opening quote, or opening activation for this calculation;
  those remain mandatory only for executable 09:00 paper orders. Never relabel
  an after-close calculation as a fill at that already-completed close.
- Live TW panel/cache reads share the canonical producer's
  `tw-public-refresh.lock` across the source read. An exclusive producer means
  retryable `waiting_source`, not a completed mixed reference/entitlement
  generation. Once that owner releases, strict SHA/count/dependency checks still
  reject real corruption. Postclose cache telemetry is owned by the current bot
  run and may recover after the provisional window only from an accepted
  official-close signal or a matching deployment's complete existing cache;
  this does not establish formal-history or broker-fill acceptance. See
  [2026-10-08 source-coherence repair](../tw_corporate_action_generation_repair_2026-10-08.md).
  A pinned Discord-only `--code-admission-only` reload does not read panels or
  assert data/GPU readiness, so it does not acquire this source lease. Its
  control lease, exact engine ACK, disabled broker orders, ledger-prefix and
  protected-owner gates still apply. Engine/GPU-ready or unpinned reloads retain
  source admission; do not treat code-only acceptance as opening readiness.
- The postclose path notification is a latency hint, not the only recovery
  mechanism: the canonical receipt-only retry controller also checks completed
  cache dependencies without importing Torch. Latest-close and full-history
  owners retain separate runtime/runway budgets; do not place the two-hour
  history restriction around their shared controller. Probe a source lock with
  a shared lease so a legitimate reader is not mistaken for an exclusive
  producer; job locks still suppress duplicate workers. Only complete canonical
  summary/weights readback across a stable generation acknowledges a wakeup.
  A dispatch, deferred exit, partial artifact or metadata-only plan is not data
  acceptance. Unchanged plans avoid repeated YAML/Arrow/model imports while
  preserving per-file and membership invalidation; actual signal consumers
  retain their full validation. Scoped maintenance installation must not restart
  Gateway, source, quote or execution owners. Measurements and native evidence
  are in [the running-service report](../running_service_optimization_2026-10-13.md).
- TW day-trade has independent publication clocks. The bounded
  post-close worker uses the completed-session receipt and official close
  panel, not live quotes, formal history, or next-session eligibility. It
  publishes each verified mode as a dated close reference. From 08:30 on a
  verified exchange session, the resident model owner runs a separate
  panel-close inference only for the current accepted source revision. It
  retries missing modes independently, uses idle model admission after
  native preparation, and stops new reference work before final opening
  arm. A source change discards the new candidate; a failed attempt does
  not erase the last good version. The 09:00 scheduler and intraday
  revisions remain the only owners of the executable opening pointer.
  A separate 08:45 stock/ETF futures reference can replace only the last
  opening-gap feature for symbols with a verified regular-session first
  print and the preceding regular-session real close of that same physical
  contract. The model uses their log return, not the raw futures price or
  settlement. This phase reuses the 08:30 accepted panel and only an existing
  idle quote session; it never opens a second login, polls history, repairs a
  cold model, submits an order, changes cash execution, or writes the ledger.
  Retained prior-session paper lots do not by themselves hold this idle lane
  when all local intents are terminal. Unverified clocks or intents,
  divergence, current cash subscriptions or a native order owner still veto
  it. Retry early provider failures before 08:42 without shifting the cut.
  The prior anchor day comes from the receipt-verified completed cash
  calendar, not the browser rollover clock or an unobserved weekday. The
  accepted partition manifest must be supported by the running release.
  Record a native attempt separately from the frozen price cut; an attempt,
  failure reason or zero observed prints does not prove model readiness.
  The first eight seconds are captured once; only an idle model may start
  before 08:51 and publication closes at 08:53. Missing/ambiguous evidence
  leaves the 08:30 inputs unchanged. The dashboard shows the count of symbols
  used, not the private Shioaji prices, and stops using this phase at 09:00.
  All reference heads are non-executable, even when they contain targets;
  display the price date, actual calculation clock and distinct phase.
  Daily acceptance checks the official calendar, close and 08:30 receipts,
  per-mode readback, the opening revision/engine ACK and public rendering
  separately. A missing upstream receipt is a reported deadline miss, not
  permission to substitute or backdate a calculation. See the
  [daily signal service map](../tw_day_trade_daily_signal_phases_2026-11-18.md).
- The unattended guardian distinguishes original phase paint, external API readability,
  due per-mode minute coverage, and prior-session inventory. Preserve the original
  missed deadline when a later attempt recovers. Reuse the shared source roster
  validator; a healthy process, equal counts or an old public frame are not proofs.
  The public hot-path readback covers status, notifications, published signals,
  live snapshot/events, signal and position detail, and minute history. Judge
  payload/session/roster separately from availability, and the 270-clock grid
  separately from both. A committed previous generation may keep the display
  usable during a newer write; it is not a new signal or a current close.
  Check physical Windows backing capacity before launching a new full official
  refresh. A proven shortfall is a dated deferral, not source acceptance; keep
  the last accepted generation and let the native schedule retry. Preserved
  close references and actual-time non-executable calculations do not count
  toward the original phase. Eligible read-only calculation modes come from
  the enabled formal paper roster, not from a static list of past incidents.
  See the [recurring-incident and recovery map](../tw_day_trade_unattended_reliability.md).
- Set the outer systemd watchdog above measured legitimate event-loop stalls.
  Keep the tighter opening path protected by its progress-aware hot/cold
  watchdog so relaxing the outer process watchdog does not relax 09:00 recovery.
  During `preopen_catch_up`, respect the existing source timeout only while
  that resolved shared command has a real live child or a recently verified
  blocked writer-lock wait. Its deadline must not slide, and waiting is not
  data readiness/model progress. Quote/model/input stages retain their original
  watchdog. Evidence and bounded owner checks are in the
  [2026-10-14 source-watchdog repair](../running_service_optimization_2026-10-13.md#0900-開盤現場入口權限與來源-watchdog-修復).
- Bound and rotate traceback logs. Service acceptance requires the Gateway to
  be connected, command sync to succeed or be explicitly deferred, all enabled
  TW modes to acknowledge the engine revision with zero lag, and logs
  since the current restart to contain no watchdog or fatal error.
- Scheduled latency-critical input work uses one session/config-fenced job per
  mode across bounded scheduler polls. A slow source preparation cannot prevent
  another mode's existing retry; cancelling a `to_thread` await is not proof
  its builder stopped, so do not replace a running job with a duplicate. Discard
  stale results after completion and retain canonical inference revalidation.
  Reports/chat run in their original delivery order after immutable publication,
  outside the input-retry loop. See the measured
  [opening dispatch and execution boundaries](../tw_opening_latency_stages_2026-10-14.md).
- TW paper publication has separate heads: `latest_signal.json` is an eligible
  session-open decision/revision; completed-close/manual references use
  `latest_reference.json`. Classify by the full opening contract, not
  `execution_preview_only` alone (real paper opening targets also set it).
  Rich-artifact completion must update the same channel under the short shared
  publication lease and original identity fence. The executor never consumes
  the reference head. Recovery uses acknowledged original artifacts, retains
  their clocks and records a separate reindex clock; it cannot invent a fill.
  See [publication separation and native readback](../tw_opening_latency_review_2026-11-13.md#2026-11-15-開盤盤後發布分流與搶先看恢復).
- GPU residency follows the same verified session/preparation window as model
  warmup, not a separate hard-coded 07:00 retention rule. Successful serialized
  idle eviction invalidates the process-hot flag; it does not change signals,
  inputs, precision or permanent-failure classification. A completed warmup
  receipt is historical evidence, not current residency. The measured penguin
  ten-minute lead and actual cold-owner readback are scoped in
  [preparation and release evidence](../completed_session_inference_cache_2026-10-13.md#盤前暖機與釋放窗口).
- A committed opening signal is not proof that a restarted Discord process has
  warm model caches. After the protected opening window, the existing no-quote,
  `write=False` warmup may recover cold caches even when the engine already
  acknowledged today's signals; active opening attempts and interactive jobs
  keep priority. The qualified reload tool defaults to plan-only; `--apply`
  performs a cutover and `--discord-only` preserves the execution owner. Require
  current model/entrypoint identities, same-run complete warmup, engine ACK and
  preserved ledger prefixes; a connected Gateway alone is insufficient. See
  [the 2026-10-15 continuation](../tw_opening_latency_stages_2026-10-14.md#discord-與完整特徵共享續修2026-10-15).
- Explicit `--discord-only --code-admission-only` recovery separates fresh
  loaded-code/Gateway/ACK acceptance from GPU readiness. Only complete same-run
  per-mode `LoadedImplementationChanged` rejections may recover a degraded
  preflight; unknown errors, active work, paper/ledger and opening guards remain.
  Report `accepted_code_admission_only`, never warm-ready by implication, and
  leave warmup/eviction to the native preparation clock. Plan/apply and final
  post-prefix checks use the existing bounded coherent ACK reader, not retained
  snapshots past heartbeat TTL. Journal proof binds one invocation and filters
  startup, fatal and warm-ready separately before taking bounded results; a
  successful marker or fatal must not disappear behind ordinary progress logs.
- A native `.env` file bind retains its old inode after an atomic manager-file
  replacement; restoring equal bytes alone does not restore namespace identity.
  For the non-secret `STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL` key only, offhours
  `service_code_release.rebind_deployment_warm_env_view` admits an exact owner,
  unchanged other env bytes and the restored manager SHA. It prepares a detached
  read-only/private mount in the **source** namespace, then atomically reveals
  it beneath the old file bind in the target namespace. Do not clone a foreign
  namespace FD or mount over an unlinked old root. Recheck full source/live-input
  identities and unchanged owner PIDs afterward. Credentials or other env changes
  still require their separately authorized normal deployment; this narrow
  operation never rewrites them, restarts trading, or touches the ledger. See
  [the 11/15 deployment readback](../tw_opening_latency_review_2026-11-13.md#2026-11-15-七模式效能續修與部署).
- Inference code identity follows the transitive repository imports of the
  canonical inference/cache entrypoints, including lazy imports, package
  initializers and literal dynamic imports. Do not fingerprint entire data or
  model directories: unrelated news development is not a model-admission gate.
  Cache parsed syntax/closure only with consumed-file generations and import
  candidate membership checks; adding/deleting an imported module must still
  invalidate admission. Real dependency changes retain the fresh-owner rule;
  never clear/rebind an old owner's admission to bypass it. See the
  [scoped-dependency repair and native acceptance](../tw_opening_latency_stages_2026-10-14.md#discord-相依範圍修正與今日訊號恢復2026-10-16).
- Production Discord may pin a verified source release with the qualified
  reload tool's `--discord-only --code-admission-only --source-release` option.
  Use private, copied (not hard-linked) code and directory-level read-only
  mounts at the canonical paths; a single-file bind does not survive an
  external atomic replacement of its target. Reconnect original configuration
  directories with live mounts; never copy credentials, datasets or checkpoints
  into the release. Verify the full manifest and actual namespace before every
  startup, then independently verify native owner, code, ACK and ledger prefixes.
  Validate parsed manager bind-path properties after daemon-reload, not only
  unit-file syntax; roll back this drop-in before restart on any mismatch.
  Native-owner verification CLIs inspect that same active source namespace,
  not a newer research workspace or an environment-variable label alone.
  Workspace edits are not automatic production promotion; later qualified
  reloads retain the configured release, including an engine-only reload's
  comparison against its unchanged Discord owner. Actual pinned-source drift
  still fails closed. See [the recurrence repair](../tw_opening_latency_stages_2026-10-14.md#loadedimplementationchanged-根因與目錄級版本隔離2026-10-20).
- Developer-side Python inspection of a sealed source release must use `-B` or
  `PYTHONDONTWRITEBYTECODE=1`: a service's read-only mount and environment do
  not protect an external root shell. Unexpected bytecode is not part of the
  manifest and must not be ignored by release verification. The 2026-11-09
  quarantine and verified readback are recorded in the
  [200 萬候選報告](../tw_day_trade_unit_mgda_2m_candidate_2026-11-04.md#1109-晚間正式上架前的交接與來源續修).
- To prepare an isolated performance change from that compatible production
  base, use `scripts/freeze_discord_code_release.py --base-release <receipt>`
  with explicit `--include-source` members. If a selected module also contains
  unrelated workspace edits, reconstruct reviewed copies below private
  `artifacts/operations` and pass their directory as `--include-root`; reject
  redirected roots/members and retain the exact source hashes. Unselected
  members still come from the verified base. Preparation neither adopts code
  nor restarts an owner; test the exact derived namespace and use the same
  qualified reload and native acceptance gates afterward.
- The same source-release owner supports an independent engine pin through
  `--engine-only --engine-source-release <receipt>`. It retains off-session,
  flat/pending-order, source-read and exact ACK gates; it does not adopt or
  restart the unchanged Discord owner. Verify the engine's unique Python child
  and exact service cgroup, not its shell supervisor. Before opening the ledger,
  pinned engine startup verifies the full source manifest and actual read-only
  namespace. Adoption preserves all six journal byte prefixes and accounting;
  an engine pin is neither a strategy switch nor immutable-journal enrollment.
  Use the engine-specific verified drop-in for replacement/rollback; never
  copy the Discord drop-in or silently reload a pinned engine from the workspace.
- An explicitly authorized off-session engine **failure recovery**, not a
  strategy/replay promotion, can use the same controller's
  `--preserve-open-inventory` with its distinct OS lease/startup hold. Stop only
  at an exact acknowledged state/journal boundary, retain a complete checkpoint,
  independently restore all mode values and verify all six journal prefixes.
  Keep the loaded engine out of its loop until native namespace, unchanged
  financial values, protected owners and fresh Gateway/ACK proofs pass; stop it
  before releasing the hold if post-start acceptance fails. No model inputs are
  consumed by this cutover, so do not equate code recovery with source/GPU or
  fill readiness. Normal flat and opening-window gates are unchanged. See
  [the 11/13 recovery evidence](../tw_opening_latency_review_2026-11-13.md#2000-持倉保留的故障復原授權與驗收計畫).
  A restored mode dict and unchanged original prefixes do not prove that later
  order/fill rows were financially committed. Require the independent audit's
  `--require-committed` journal/projection fence and preserve unknown appended
  outcomes for reconciliation. Do not batch a settlement's orders/fills through
  an order-only context: its recovery boundary needs a financial transaction.
  Live post-release watchdog and browser/API checks remain separate acceptance;
  a failed one must not be relabeled by the earlier code-preservation result.
  Terminal paper close uses `paper_mode_financial_decision_v1`: compute the
  unchanged mode accounting privately, durably retain before/after mode objects
  and exact journal parents/rows, then materialize one batch per journal before
  publishing the checkpoint. Native owner redo consumes only that recorded
  decision; unknown tails or checkpoints fail closed, and read-only callers do
  not append fills. Keep financial decision objects, published commit receipts
  and recognized-row indexes as recovery references, not disposable caches.
  Explicit legacy recognition uses `reconcile_tw_day_trade_terminal_commit.py`;
  its v2 tool recomputes source/accounting under the writer lease before apply.
  Preserve all raw duplicates, project only the approved duplicate clocks, and
  retain the mode's recognition scope across normal session registration.
  Other `Wants=` dependencies can re-start an inactive failed engine even when
  the guardian timer is stopped; a temporary recovery inhibit must remain until
  the qualified code is installed and the control lease owns startup. A stopped
  source's exact financial receipt is not a fresh native heartbeat. See the
  report for measured native/benchmark distinctions and remaining failure cases.
- WSL schedule-clock verification distinguishes the platform PHC-driven chronyd
  servo command from measured host-relative drift. Keep the 500ms offset bound,
  uncertainty, same-boot identity and five-sample recovery. A kernel correction
  above 500ppm remains inadmissible without independent Hyper-V PHC tracking:
  v2 requires a 30–600s same-boot interval whose offset change plus BOTH sample
  uncertainties bounds drift to 500ppm. Failed sources or other offset failures
  cannot be cleared by that proof; do not stop an unseen root chronyd merely
  because distributions cannot see its PID. Preserve v1 faults during migration.
  The 2026-11-14 section of `docs/tw_opening_latency_review_2026-11-13.md` records
  the source, regression tests and native receipts separately from opening SLOs.
- Healthy FinMind opening retries have a bounded wake clock inside the shared
  fan-in, not behind slow MIS/broker completion or the scheduler's next pass.
  Keep shared snapshot single-flight, request-start cadence, accepted facts,
  unresolved deltas and provider error/quota backoff. The native daily opening
  audit is an independent no-network, journal-only observer: freeze the enabled
  mode roster before open, retain real owner preparation context and original
  publication/full-target commit clocks, and never overwrite the first deadline
  assessment with replay or late repair. Missing scope/evidence remains unverified;
  a successful audit process is not a passed trading SLO. Scoped installation
  uses `scripts/install_discord_bot_service.sh --opening-audit-only` without
  restarting market owners. See [daily evidence and measured limits](../tw_opening_latency_stages_2026-10-14.md#11秒日常驗收與獨立-finmind-喚醒2026-10-16).
- FinMind connection reuse and decoded full-market views are source-owned, not
  worker-thread/model-owned. Fence date/open gate/PID/credential rotation and
  preserve original receipt clocks on reuse. Retain full-payload coverage and
  missing reasons independently of shrinking model gaps; consumer-delta events
  only establish lower bounds. Measure response headers/body, validation,
  source-local first valid/full coverage and durable model input separately;
  cached data, missing rows and HTTP success are not fresh market-wide evidence.
  See [source forensics and paired measurements](../tw_opening_latency_stages_2026-10-14.md#finmind-首筆全量測速與449檔根因2026-10-16).

## TW Day-Trade Engine Responsiveness

- The ledger/execution loop owns watchdog liveness. Historical-query progress
  may publish status, but must not keep a stalled execution loop falsely alive.
- Opening execution timing observes changed target quantities only after the
  canonical state/projections are durably committed. Original publication,
  registration, first paper fill and full-target completion are separate clocks.
  Replay event times, cash-only modes, cancelled unsized targets and completion
  found after restore cannot manufacture live opening SLO success. Observer I/O
  failure stays visible without blocking liquidation or changing the ledger.
- Missed-open source recovery runs off the ledger loop, publishes each resolved
  symbol durably, and releases each mode from its own source dependencies rather
  than waiting for every mode. Prune only provably zero whole-lot targets using
  frozen session sizing NAV; carried inventory and unknown prices remain in scope.
- Opening acquisition contract v4 distinguishes positive same-session opens,
  fresh official zero-volume/no-first-print evidence, and unknown source failures.
  The existing input quorum may count the first two as resolved observations;
  response rows alone, stale timestamps, or a ready flag cannot prove readiness.
  Proven absence uses `last_real_completed_trade_no_first_print_model_only_v2`:
  carry the most recent finite positive completed-session close with positive
  source volume, skipping zero-volume/reference-only days. Keep the source date
  and carry marker; never fill raw opening, volume, executable price or ledger
  fields with that model reference. Missing source evidence retains the feature
  sentinel and cannot count toward readiness. `alive_mask` is panel observation
  coverage, not evidence of a listing/delisting transition.
  Live reads and recovery recheck absence evidence's own age (15 seconds by
  default), not the latest merged row's receipt time. Later stale broker rows
  cannot refresh an old MIS absence proof. Preserve historical proof clocks in
  receipts and distinguish expired evidence from current no-first-print evidence.
  Positive-open completeness remains a separate, truthfully incomplete metric.
  Preserve accepted opens and retry unknown inputs through the shared source owner.
  Full-market snapshot endpoints are single-flight across model deltas. FinMind
  uses a bounded one-second request-start cadence only in the first eleven
  opening seconds, then ten seconds; its approximate data refresh interval is
  not a client rate limit or a fill SLA. Valid old-date responses remain a data
  wait, while transport/permission/quota backoff and all source-clock checks
  remain intact. Read-only 08:30 acceptance and its final revision fence use
  shared leases; escalate and revalidate only for real source mutations. See
  [the 11-second investigation](../tw_opening_latency_stages_2026-10-14.md#finmind-開盤補查與-11-秒目標2026-10-16).
  A mode's retry must not starve source repair between actual inference attempts.
  Under the default `opening_once_v1` signal-update policy, after publishing
  the immutable original model weights once, an unpriced target
  remains a per-symbol unsized `waiting_source` order, not a discarded cash target
  or a reason to rerun the whole model. Freeze its original session NAV; size only
  after real same-session price/limits and causal non-trial evidence arrive, and
  cancel unopened targets when the 13:20 exit window begins. Preserve eligibility,
  short permissions, lot/tick rules, causal quotes, and the original fill policy.
  The explicitly authorized candidate `progressive_open_reference_rebalance_v1`
  instead publishes immutable revisions when genuine session-opening inputs
  change, coalesces superseded work, and reconciles targets against actual paper
  inventory. It requires `known_prior_trade_provisional_v1`, a causal full-target
  paper fill policy, and matching revision/model fingerprints. Source-receipt
  churn or later Bid/Ask ticks alone do not rerun a session-open model. A default
  configuration, a candidate benchmark, or a source freeze does not enable this
  policy in production. See [the candidate contract and measured boundary](../tw_opening_latency_stages_2026-10-14.md#逐版訊號與已成交庫存再平衡候選2026-10-24).
  Exchange timestamps and local receipt timestamps remain distinct; a fresh
  delivery of yesterday's row is not today's opening. See the initial
  [2026-10-07 repair](../tw_opening_source_recovery_2026-10-07.md) and its
  [2026-10-08 quorum/pending-target correction](../tw_opening_latency_repair_2026-10-08.md).
- The live TW opening source owner starts every configured provider over the
  current official TWSE/TPEx regular stock/ETF trading universe concurrently.
  A dated ISIN registry plus official halt/status receipt is refreshed during
  preopen preparation (final-arm rechecks receipts older than 15 minutes), not
  fetched under the opening/model lock. Model coverage uses its intersection
  with that official universe; historical `alive_mask`, positive volume and a
  fixed count are not current market-membership authorities. Keep the complete
  checkpoint symbol axis, report official symbols absent from each model, and
  never backdate a midday registry observation into a historical signal.
  Generic halt/financial-stop feeds do not cover every ETF split suspension.
  The same preopen registry collector can use reviewed locations in
  `configs/tw_official_fund_suspensions.json`: require the actual TWSE notice
  body to confirm the symbol and stop/resume dates, archive its bytes/hash and
  bind the additive notice manifest to the existing registry fingerprint.
  Keep the listing, mark only the dated `[stop, resume)` interval halted, and
  expire it on resumption. Do not infer a halt from zero volume, missing quotes
  or old closes; do not rewrite past registries/ledgers or claim all future fund
  notices have been discovered. See the 2026-11-14 opening review.
  The owner accepts incremental batches and persists verified
  inputs before releasing the existing quorum. Slow/failed providers cannot
  cancel winners or hold the model mutex; later attempts reuse accepted facts
  and retry only unresolved deltas. Preserve conflicting raw observations and
  the complete requested universe. Shared IPC progress is cumulative, and native
  callback parsing/network waits stay outside the stock-cache and execution locks.
  Avoided-query accounting runs outside the cache lock, after native Snapshot
  submissions, so its durable I/O overlaps the existing callback wait without
  extending the original timeout or dropping query accounting. Shared quote
  responses may negotiate local-only `msgpack_v1`; legacy/unknown negotiation
  and unavailable native codecs retain JSON. Preserve float64/non-finite
  placeholders, signed zero, int64 clocks, flags and exact snapshot axes;
  never use native-only type coercions, pickle or binary public/source receipts.
  Client telemetry records the actual codec/bytes and read/decode/materialize
  spans. Diagnostic `wait_idle` drains complete provider jobs, including input
  fsync and final journal writes, not merely cleared network inflight flags;
  that barrier does not delay the model's existing quorum return. See the
  [latest-standard paired measurements](../tw_opening_latency_stages_2026-10-14.md#最新口徑重測與本機傳輸續修2026-10-22).
  The pre-open transport probes are also independent: one proven responding
  source may warm the model, but cannot bypass actual 09:00 source coverage,
  eligibility or execution evidence. Daily `*.acquisition.jsonl`, the scheduled
  opening-attempt log and engine entry telemetry have separate measurement
  boundaries; a source quorum, paper fill and broker fill are different proofs.
  Native Shioaji stock Snapshot wall-clock timestamps are localized to Taipei
  before conversion to UTC milliseconds; do not shift their clock by eight hours
  or silently rewrite historical receipts. The shared quote worker remains in
  the existing simulation engine process/session, not another login. See the
  [multi-source implementation and bounded measurements](../tw_opening_latency_repair_2026-10-08.md#多源平行開盤取價2026-10-08-續作).
- Opening acquisition may bootstrap from the verified current official universe
  before any model creates today's price receipt. Do not make source repair
  depend on successful inference, or bypass corrupt/foreign receipts to obtain
  that independence. Redundant calendar refresh must yield around opening when
  the official calendar is already verified; check admission both before and
  after waiting for its writer lock. Unknown calendar bootstrap and model source
  consistency checks remain separate. An MIS transport circuit may admit one
  single-flight half-open requested-symbol probe; parsed stale data proves only
  transport recovery, never opening-price validity or full-market completion.
  Preserve permission/quota backoff and the complete universe in telemetry. See
  [the 2026-10-21 forensics and full-axis recovery comparison](../tw_opening_latency_stages_2026-10-14.md#完整開盤取價與-mis-斷線恢復2026-10-21).
- A current-session Snapshot book may supply explicitly labelled indicative
  valuation only. Unknown `simtrade` remains unknown; these fields must not
  supply execution prices, volume, bracket triggers or non-trial evidence.
  Missing liquidation-side prices remain stale, including locked-limit books.
- Subscription rotation must respect the provider's subscription cap. Faster
  reconciliation is not proof of complete executable-price coverage. Preserve
  missed opening SLO and missing minute-curve evidence after service recovery.
- The opt-in native paper entry contract
  `paper_entry_observed_open_subscription_capacity_v1` uses a current,
  officially rostered, verified real opening observation only for a pending
  entry excluded by the current subscription capacity. The engine flag is
  `STOCKAGENT_TW_CAPACITY_OPEN_ENTRY_PROXY=1`; the default is disabled. A
  fresh book, unknown capacity, source/roster conflict, halt, trial quote,
  or an active/unresolved broker intent must not take this path. Preserve
  risk, whole lots, tick limits and strict TP/SL interior checks. Use the
  actual paper booking time, record the separate open observation/availability
  bounds and source generation, and do not export the private proof or count
  it as a best-quote fill. No substitute quote for marks, reductions, exits,
  or the broker path. Stage the gateway redaction before enabling the engine.
- An original-session research short blocked on terminal evidence can use
  `settle_tw_day_trade_official_close.py --only-market ... --research-residual-symbol ...`
  to prepare a scoped plan. Maintain the original session, native 7% research
  expense calculation and original execution rows. A 13:30 explicit collector
  zero is evidence of zero capacity; an absent/malformed bar is not. The
  independent verifier checks the original source/receipt and explicit raw
  zero for the exceptional case. Apply only through the original engine/curve
  leases and rollback/readback workflow; a source-verified candidate is not
  evidence of a completed apply or complete interior minute history.
- For a sparse paper before-image, size the verified fixed representation, not
  a second copy of the live raw signal tail. [The capacity estimator](../../scripts/audit_tw_day_trade_fixed_restore.py)
  charges the other members, per-entry metadata and scratch overhead. [The independent restore](../../scripts/verify_tw_day_trade_d_restore.py)
  verifies the entire logical stream and raw tail before detaching it, then
  discards the local carrier and verifies a physical D generation and isolated
  restart. The fixed D verifier captures the native SQLite database and WAL
  together inside the same short, before/after-checked paper ACK read-set. It
  carries the immutable member SHA/size, original revision, engine identity,
  and commit ID rather than copying a later live WAL or preserving process
  locks in SHM. Read it independently in normal SQLite read-only mode so
  uncheckpointed committed rows count. A legacy restoration without this
  proof does not verify the paired generation. All remaining journal and
  membership checks still apply. A temporary guest percentage exception is exclusive to auto-cleaned
  private scratch; it does not waive backing-volume, RAM, E or D admission,
  change the live ledger, or authorize promotion. [The coverage check](../../scripts/check_tw_day_trade_recovery_scopes.py)
  joins signed positions by original session, mode and position identity;
  passing it does not establish a Shioaji fill or replace a fresh commit fence.
- For a verified D-backed paper close, qualify hard links and the final
  directory exchange on the ledger's **mount ID**. Equal device numbers are
  insufficient across bind mounts. Keep the receipt path in
  `artifacts/operations`. The [adoption helper](../../scripts/prepare_tw_day_trade_d_adoption.py)
  can use the corresponding `service_data/operations` path only after proving
  the same directory inodes and mount. Retain the original root, exact journal
  prefixes and independent image. Never substitute copy/delete for an atomic
  exchange. See [Penguin recovery evidence](../rsi_composition_2026-12-21.md#penguin-模擬帳務).
- A historical minute count belongs to the selected mark. An independently
  labeled count from the same signal's current committed inventory can explain
  a discrepancy. Keep the distinct clocks, no-fill receipts and stale flags.
  Do not apply another date's manual settlement to the selected session.
  Off-hours `scripts/maintain_tw_day_trade_minute_curves.py --catalog-only --no-fetch`
  uses the existing lease to refresh derived views without ledger repair.
  Require source-generation, date and roster agreement, or use original rows.
- Keep total record counts separate from date-index readiness. A compact view
  can show pending counts while the detailed reader verifies the source.
  Reuse a decoded history file's raw day-row count only for the identical
  file generation. A unique-position list and overnight archives have different
  cardinality. The [private cold-read checks](../rsi_asof_2026-12-21.md#penguin-帳務和查詢)
  cover both full and missing count proofs.
- Minute-curve upkeep uses the existing `stockagent-tw-day-trade-minute-curves`
  timer/path owner. Automatic repair targets only the latest completed stock
  session, pins the native opening roster and calendar, and yields throughout
  the next stock live-priority window. Midnight, weekends and a busy evening
  cutover do not discard a due repair. Do not insert earlier executions behind
  a later completed session.
  A latest-session retained **valuation** may need a verified earlier chart.
  Only its postclose owner may rebuild one earliest missing marks-only prerequisite
  per pass, recheck the source/committed inventory and then retry the target.
  A registered source request or an independently verified chart never updates
  the financial account. Unknown subscription elections stay unresolved.
  See the [12/11 evidence and repeatable public checks](../tw_day_trade_dashboard_acceptance_2026-12-11.md).
  The independently confirmed session is also checked when no account
  recorded a close; ledger activity is not the denominator for detecting a
  fully missed session. The census checks all 270 regular clocks, separately
  reporting missing marks, cash-only observations and unverified valuations.
  Never rerun the opening of an account with accepted fills. Route a complete
  account to retained-book revaluation. For an interrupted intraday account
  with retained inventory or working orders, the same postclose owner may
  stage a **private** continuation from the last committed targets using
  `scripts/replay_tw_day_trade_interrupted_session.py`. Use the original day's
  downloader minutes, transaction tape for an interrupted partial minute, and
  the actual publication clock; do not treat an artifact without an execution
  pointer as a sent order. Preserve original fills and every prefix revision.
  Require independently checked quantities, fees, NAV, 270 points and a
  generation-bound restore before booking. A private candidate is not a
  published curve or a broker fill. Independently rebuild its source-backed mark delta;
  append it with the normal guarded exchange without changing the financial
  account or accepted close. Carried valuations remain explicitly marked.
  A receipt-backed pre-record-date halt for a pure loss-reduction share replacement can
  instead produce only a non-executable chart of the retained old-share book.
  Require the issuer's original pre-halt filing and later share-exchange record
  date, the verified prior stock session, a matching positive-volume old-share
  minute close and official close, and no contradictory print in any intervening
  official trading session. Cash dividends need the dated source for the
  instrument (company disclosure for a stock, distribution report for an ETF).
  Never apply the new share ratio, book a distribution, infer a fill or change
  the account. A live quote/mark timestamp alone does not invalidate that
  chart, but any position, basis, fee, price or financial-journal change does.
  It consumes the canonical downloader output without another broker login.
  Start at the end of the stock live-priority window. Receipt changes wake the
  same owner immediately; only an unchanged input generation is throttled.
  When an official opening print is unresolved, the native public downloader
  can request just the exact completed session's two TWSE odd-lot reports.
  A regular board-lot nontrade requires all four daily OHLC cells to explicitly
  report no trade and exact reconciliation of shares, trades and TWD across
  both odd-lot reports and the daily aggregate. Odd-lot prices are never fills.
  First reuse exact upper/lower prices explicitly published in TPEx's prior
  completed session for the next verified stock session. The due day's official
  range must lie inside both bounds; never synthesize a missing reference price.
  Other whole-lot targets missing dated price limits are queued with the
  existing FinMind owner using a deterministic session/scoped request. The
  private projection must verify every exact-session finite boundary before
  replay resumes; pending, unknown, and no-limit responses remain blockers.
  For primary-source symbol gaps, a private projection can reuse the retained
  FinMind day receipt only with same-day official price/volume and share-unit
  validation. A selected sparse tape can prove that an empty minute has no
  board-lot trades only after reconciling the whole day's shares and OHLC, with
  official traded amount inside the summed observed price bounds and separate
  odd-lot and fixed-price phases accounted for. This proves no fill opportunity
  for the absent clock; it does not insert a bar or export private prices.
  The worker publishes only independently verified paper candidates with the flat ledger,
  capacity reservation and atomic exchange guards, and retains the prior ledger.
  Check for a competing cutover before allocating a private successor; recheck
  under the final control lease before touching the native owner.
  `postclose_recovery/DATE/latest.json` (next to the minute-curve status) keeps
  attempted modes, the next retry and exact apply receipt. A `waiting` receipt
  is not a completed repair. Do not apply a missed execution to an account
  that has advanced to a later session. Install the schedule without starting
  trading owners via `scripts/install_tw_day_trade_simulation_service.sh --minute-curves-only`.
- The continuous TX comparison owns a separate dated, physical-contract
  frontier. An explicitly failed/stopped live capture may be replaced for a
  closed session by the canonical historical TXFR1 receipt, provided its data
  hash and resolved physical contract agree with independent expiry evidence
  and all retained identity claims. A contradictory manifest, missing first
  book or absent receipt remains a gap. Extend only the contiguous verified
  prefix of the official calendar: a newest-day gap does not block earlier
  ready dates, and a missing middle session cannot be skipped. The minute owner
  re-reads exact comparison points after publication; no strategy fills are
  written by this benchmark path.
- The public carried-valuation view reuses bounded private economic-window
  proofs by market, verified ledger-index lineage, exact selected date/byte
  spans and decoder ABI. A late row in a selected session or an unproved
  rewrite restores the original exact dated read. Do not union different
  windows before decoding legacy receipt inputs: native schema inference can
  change the canonical JSON digest. An object/hash or accepted financial
  source recheck is still required, even when the derived proof is cached.
- Evidence and regression commands: [2026-10-01 web-service repair](../tw_day_trade_web_service_repair_2026-10-01.md).

## TAIFEX Live Strategy Dashboard Contract

- Before the multi-worker runner freezes its one shared held-option subscription
  snapshot, run the strategy engine once in settlement-only mode under the same
  engine lock.  Cash-settle an expired weekly cycle and any expired
  `put_call_parity_tx` package only from the official TAIFEX final-settlement
  parquet, then snapshot the remaining current contracts.  Missing official
  settlement or malformed leg metadata must fail closed. A residual futures
  hedge fails closed unless the explicit paper-recovery policy below is enabled.
  Do not require an expired contract to remain in the next trading
  date's Shioaji catalogue; that ordering deadlocks settlement before startup.
- Contract v13 adds user-authorized `--recover-expired-cycle-futures` (runner
  `SHIOAJI_TAIFEX_RECOVER_EXPIRED_CYCLE_FUTURES=true`, default false). Preserve a
  verified backup before enabling it. Settle expired options from the official
  receipt, freeze futures identities from the matching original-cycle status,
  and preserve nonzero futures until fresh non-trial same-contract five-level
  depth can completely reduce that strategy to zero. Missing/mismatched contract
  evidence remains blocked; insufficient depth retries without inventing a fill.
  No new cycle, calibration, parity entry or risk expansion runs while reduction
  is pending. Paper repair disables broker orders persistently, records its
  actual receipt/execution times and explicit repair reason, and resumes through
  the existing worker 0 after reduction. It is not a backdated 9/18 or broker fill.
- Dashboard v9 ages valuation evidence against the observer clock. Preserve the
  original source trading date; `observed_trading_date` describes today's session,
  not a backdated mark. Historical cache invalidation uses marks/backfill versions
  plus the shared strategy/capital projection inputs, not every status heartbeat.
  Reject persisted caches from an old dashboard schema. If a changed source is
  more than two minutes ahead of a cached curve, rebuild the actual projection
  instead of amplifying days-old data through stacked stale-while-refresh caches.
  The UI distinguishes current strategy health from a curve still catching up.
  The native prewarmer keeps the default 1d generation current on mark changes
  and stops with the server. TAIFEX public history does not add a second SWR
  layer; the native projection is its single refresh owner.
  History cache v2 freezes one source timestamp upper bound across native and
  canonical readers; marks appended during a rebuild belong to the next query.
  The anchor includes verified replay generations as well as the live ledger.
  Ranges share a projection only when their effective source window and bucket
  geometry are identical; on a short history, quarter/year/all need one full
  scan, not three. Warmup 503/timeout observations remain visible and are retried
  without a page reload. They are not accepted as data completion or zero latency.
  The read-only physical projection may use role-local `base_delta_v2`: reuse a
  fully verified v1 inode, keep an immutable base plus a small delta, and compact
  at the declared source-tail bound. Changed sources still require complete
  retained-prefix SHA and generation fences; preserve the canonical parser and
  query/accounting/schema. Pinned payloads and the original source lease span
  the query. Never rewrite closed sources merely to create a fresh deployment
  receipt: native reader adoption and a natural new-source update are separate
  proofs. See [measured rollout](../penguin_service_storage_layout_2026-10-15.md#1016-0520-續修taifex-曲線投影重用固定歷史與小型增量).
- Verify paper repair with `scripts/verify_taifex_web_recovery.py`: supply the
  verified `--backup-dir`, original `--capture-id`, output directory and local /
  public `--url` values. It checks preserved ledger prefixes, official source
  hashes/intrinsic values, raw captured five-level fills, every strategy's current
  curve endpoint, read-only HTTP behavior and native responsive interactions.
  With `--observe-minute-refresh`, the browser must observe the actual scheduler
  advancing its endpoint without reloads. The public warmup probe injects one
  browser-only 503 and verifies waiting/retry/real-API recovery without changing
  production sources or caches; real HTTP failures remain separate in receipts.
  Browser `cpu-2d` verification is explicit and does not prove GPU/WebGL readiness.
  The [2026-10-13 recovery acceptance](../../artifacts/operations/taifex_web_repair_20261013/accepted-release/acceptance.json)
  verified 28 original futures reductions and 108 option settlements against
  preserved ledger prefixes and original price evidence, plus all seven ranges
  on local/public APIs and laptop/tablet/phone browser widths. It did not replay
  the historical interruption or establish actual broker fills.
- Successful expiry settlement is a continuous-roll boundary, not a terminal
  strategy state.  On the first complete fresh Bid/Ask set, alive weekly
  strategies select the nearest listed weekly expiry strictly after the current
  TAIFEX trading date, while `put_call_parity_tx` scans the current TX future's
  same-expiry monthly TXO pairs.  Repeat this data-driven transition at every
  expiry; never revive an absorbing-ruin ledger or fabricate a roll from stale
  depth.
- Active-cycle restart compatibility may reconstruct the old shared ATM
  Call/Put pair only for pre-v5 execution states.  A current flat, pending,
  futures-only, ruined, or independent parity ledger must remain exactly flat
  across restart.  Contract v9 repairs only the evidenced v8 corruption shape:
  exactly one active-cycle Call plus one Put whose net deltas are both zero in
  the immutable ideal trade ledger; ledger-backed positions remain untouched.
- The Shioaji TAIFEX strategy engine runs only on market-data worker 0. At the
  start of every multi-worker capture, read the persisted non-zero option
  positions exactly once, pass the same code snapshot to every worker, and pin
  each required complete Call/Put pair ahead of the ordinary ATM selection so
  it remains within worker 0's 100-contract cap. Missing, expired, incomplete,
  or over-capacity held pairs must fail startup closed.
- Construct the engine from the option contracts actually assigned to worker 0,
  then assert that every persisted held option code is subscribed before
  reconciliation or strategy steps. Generic fleet coverage on another worker is
  not strategy valuation coverage.
- Keep dashboard feed coverage, held-leg subscription/book coverage, fresh
  executable strategy valuation, recent explicitly labelled `CARRIED`
  valuation, and unavailable valuation as separate metrics. Never show generic
  `100/100` callbacks as proof that all strategy curves are currently valued.
