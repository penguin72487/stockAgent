# Explainability and reporting contracts

Use the [functional inventory and read-only acceptance](../explainability_functional_audit_2026-11-30.md)
to distinguish live capture, exact replay, full-rank evidence, real browser
readback, offline research and access control. A sample or an HTTP 200 is not
end-to-end acceptance.

Use when changing attribution, feature screening, cross-asset analysis or walk-forward visuals. Preserve the requested coverage and fixed comparison-window contracts. Measured GPU settings apply only to their recorded shapes and must be re-profiled for a different run.

## Explainability Contract

The following coverage, method and selection defaults govern the named
explanation reports. They do not prescribe which features a new strategy
must learn. Attribution that uses final test outcomes cannot feed model
selection. Keep sample-limited findings scoped to their observed support.

The user wants detailed model explainability to detect strange rules and judge strategy trustworthiness.

Expected explainability workflow:

- `run_fintech_python explain_model.py` should default to drawing the full explainability set unless the user asks for a smaller run.
- Do not generate Top-K/Top-N explainability tables or charts. Default portfolio
  attribution must cover every tradable non-zero position and report both
  position-count and gross-exposure coverage. Persist the complete sampled
  date-symbol inventory, including flat and masked rows, so omissions are auditable.
  Present high-dimensional results as complete matrices, distributions, cumulative
  coverage curves, or full machine-readable tables rather than rank truncation.
- Persist an explainability completeness table that reconciles decision-inventory
  rows, attributed positions, gross exposure, and enabled lookback-by-feature
  cells. Distinguish completeness within sampled dates from date coverage; an
  explicit exhaustive-date run must remain available without changing model semantics.
- Analyze all folds when making model-level claims.
- Keep `training.explain_after_each_fold: false` by default so training VRAM/time stays focused on train/eval/test artifacts.
- Generate explainability after training with `run_fintech_python explain_model.py`, which defaults to scanning all folds that have `checkpoint_best.pt`.
- Only enable `training.explain_after_each_fold: true` for deliberate smoke/debug runs, because paper explainability can be slow and VRAM-heavy.
- All model explainability and feature-screening calculations have one fixed
  comparison window: the first calendar year of each fold's test split, using
  every valid date after the in-split lookback. This is a correctness contract,
  not a default. Explainability has no train/validation split selector and no
  alternate test-year coverage selector. Do not reintroduce config fields, CLI
  flags, aliases, or helper branches that allow train/validation rows, later
  test years, or the complete future test tail into an explainability
  calculation. Positive within-year date limits remain explicit smoke/debug
  reductions only. Analyze all folds before making model-level or feature-
  selection claims so every fold contributes one comparable test year.
- Feature-selection screening must require every configured fold checkpoint and
  process every valid date in the fixed first-test-year window. Do not add fold
  subset or date-sampling CLI options to the screening runner; only reuse saved
  attribution files after validating identical complete coverage.
- The active explainability feature-selection rule keeps a feature if either
  Gradient x Input or Integrated Gradients is non-zero in at least one fold.
  Disable/comment a feature only when both methods are exactly zero in every
  configured fold; do not apply a small-contribution threshold unless the user
  explicitly changes this rule.
- Standalone `explain_model.py` must enable gradient × input, Integrated
  Gradients, feature-time perturbation, surrogate SHAP, regime analysis, fold
  stability, aux diagnostics, and all eligible cuML UMAP projections. Cross-asset
  GPU work is an independently scheduled project: run `cross_asset_model.py`,
  which owns cross-asset shocks, attention flow, validated transmission, role
  embeddings, and graph explainability. Its default artifacts live under the
  explicitly selected training root at `explainability/fold_XX_test/`, alongside
  the other fold explainability products. Do not add a compatibility cross-asset switch
  back to `explain_model.py` or the training CLI; the standalone runner is the
  only execution entry point.
  Chunking may change execution shape but must not omit outputs within the
  selected project.
- `cross_asset_model.py` has a fixed coverage contract: all configured folds,
  canonical `checkpoint_best.pt`, the first calendar year of each test split,
  and every valid date after the in-split lookback. Do not reintroduce
  fold/checkpoint/split/date-sampling/all-test-years CLI paths. Torchrun ranks
  independently own whole folds; do not wrap the model in gradient DDP.
- On the measured dual-RTX-5090 TW public shape (`L=32`, `S=2735`, `F=131`),
  use BF16, temporal-stock embedding reuse, compiled post-temporal forward,
  `source_chunk_size: 128`, automatic `row_chunk_size: 32`, and
  `max_repeated_rows: 4096`. The 4K scenario batch measured about 45.4k
  scenarios/s/GPU before source-score scatter vectorization and about 47.2k
  afterward, with 96.8% average SM utilization and roughly 99% of the measured
  required-kernel roof. An 8K batch reserved about 28.9GiB without material
  throughput gain and 16K OOMed; re-profile before changing the 4K default.
- Accumulate cross-asset metrics on GPU and transfer once per shock. Production
  output stores the complete numeric metrics once in compact edge Parquet plus
  source/target/shock lookup tables; do not duplicate the same full-universe
  values into dozens of dense matrix files.
- Cross-asset graph figures must not use Top-K/Top-N node or edge selection.
  Render every inter-symbol edge in the directed topology adjacency map and
  every graph node in importance/self-influence figures. Sparse tick labels are
  a layout choice only and must not omit matrix cells, graph metrics, or
  betweenness computation.
- Long standalone explainability stages should expose tqdm progress with ETA and
  throughput. Persist per-stage compute/write/cross-asset timings plus CUDA peak
  memory in the fold explainability timing artifacts; `--no-progress` may hide
  terminal bars but must not disable timing collection.
- Paper-grade explainability is the default report style:
  - `explain_report_style: paper`
  - `explain_plot_theme: paper`
  - `explain_shap_enabled: true`
  - `explain_shap_mode: score_head_surrogate`
- Use local artifacts under paths such as:
  - `data_yahoo/tw_stocks/lookback16/explainability`
  - future lookback-32 explainability outputs
- Inspect:
  - feature importance: gradient, integrated gradients, perturbation weight delta
  - time importance by lookback day
  - feature-time heatmaps
  - correlations between raw features and scores/weights
  - stock contribution and concentration
  - aux summaries for enabled latent factors and/or market tokens
- Dense explainability plots should use RAPIDS/cuDF/Datashader when available.
- Dimensionality reduction for transformer aux tensors should use cuML UMAP, not PCA, for the default explainability projection path.
- Aux UMAP projection outputs live under `aux_projections/*.csv` and `plots/aux_umap/*.png`; use them to inspect stock embeddings, enabled latent factors/market tokens, and token collapse/regime clustering.
- Be cautious with perturbation `score_abs_delta` when masked scores use sentinel values such as `-1e9`; prefer weight deltas, rank changes, gradients, and integrated gradients.
- Report concentration, turnover, drawdown, and time-attribution issues plainly.
- Report presentation follows the content and the user's selected format;
  Markdown is not mandatory. The paths below describe the current generator's
  artifact contract, not a restriction on HTML, PDF, interactive or other report
  views. Preserve artifacts consumed by existing readers and acceptance checks.
- Paper outputs should be generated under:
  - `plots_paper/*.png`
  - `paper_tables/*.csv`
  - `paper_explainability_report.md`
  - `paper_explainability_summary.json`
- If `config_lookback` and attribution lookback differ, the paper report must warn that the artifact is not a complete explanation for that lookback.

Plot/backend rules:

- PyQtGraph is for live scalar monitoring from streams such as `epoch_curve.jsonl`; do not put a GUI event loop in the trainer main path.
- Plotly is for optional interactive dashboards from saved CSV artifacts; do not make Plotly a required training dependency.
- SHAP for `transformer_base_portfolio` should use score-head/surrogate SHAP by default. Do not run full `[batch, lookback, symbols, features]` tensor SHAP except as a tiny explicit case study.
- Datashader is the preferred backend for dense scatter, UMAP projections, and GPU-resident high-cardinality plots.
- Do not use Datashader point rasterization for small discrete feature-time matrices; use true grid heatmaps with visible cells, colorbar, subtitles, and `t-0/t-1/...` labels.
- For US full-universe explainability on a 16GB GPU, do not put all sampled days on CUDA at once. Use row microbatching around 4 sampled days for `S≈16800`; measured 32-row explainability completed with ~8.9GB peak VRAM, while 8 rows without row microbatching reached the 16GB ceiling.
- Keep perturbation feature-time batches small for full-universe explainability. Larger perturb batches reduce Python loop count but were slower in practice: a 4-row smoke run with perturb batch 4 took much longer than perturb batch 1 because each forward became a worse large-batch attention workload.
- Cross-asset transmission should chunk both source symbols and sampled rows. Keep `source_chunk_size * row_chunk_size` bounded around 8 repeated rows for `S≈16800` unless a fresh VRAM profile proves more headroom.
- Project-owned cross-asset graph processing and graph explainability should default to cuGraph (`explain_cross_asset_graph_backend: cugraph`). Do not implement new project graph analytics with NetworkX. Keep `networkx` only as an environment/runtime dependency required by PyTorch `torch.compile`/functorch internals; removing it breaks compiled training.
- Static PNG chart labels should avoid CJK text unless a CJK-capable Matplotlib font is confirmed; use ASCII feature-group labels in plots and explain them in the accompanying report.

## 即時逐版分數歸因

This separate read model does not modify the fixed first-test-year research
contract or reuse the gross-weighted portfolio explanation as a stock score.
The published scalar head has the same selector as the live masked model
(`centered_score_logits`, else `score_logits` or `rank_logits`). Its complete
eligible, unrounded Float32 score vector must reproduce exactly before any
attribution; a detached gradient adapter must also match both native endpoints.
The comparison uses the most recent available **earlier trade date** with the
same checkpoint, code, resolved config, phase, ordered axes and comparable input
window. The reference is fixed per revision, including across worker restarts.
The original mask remains fixed for all evaluations. No neutral zero,
future candle, or merely matching rounded score substitutes for evidence.

Compare actual model/session cutoffs, not a weekend publication date. The model
implementation is normally the exact producer digest. A directed, reviewed
publication-only change requires an archived diff showing no change to features
or scoring, the same checkpoint/config, runtime and ordered axes, AND exact
reproduction of the entire earlier published Float32 vector under its own mask
by the current scorer. Preserve both implementation identities and the proof;
only the subsequent comparison uses the current mask. Never generalize such a
pair to unreviewed adjacent releases. See [private score baseline repair](../tw_score_baseline_2026-11-29.md).

Treat the 08:30 accepted preopen reference, 08:45 stock-futures cut, 09:00
cash-opening/intraday revisions and post-close accepted reference as separate
phases. The producer hook runs only after the durable execution pointer or the
canonical, phase-specific reference head commits; a prepared reference artifact
does not count. A missing futures cut or unaccepted source is a missing phase,
not an eligible cash-opening input. A completed-session forward cache holds
output, not the original input. Neither a stored score nor a later close can
explain an earlier opening revision.

Enable `STOCKAGENT_TW_SCORE_CAPTURE=1` only in the reviewed TW signal role.
It also has to be inherited by the isolated close-reference owner. It enqueues
immutable CPU references; no provider, model, Parquet scan, hash, or disk write
runs on that publication path. The writer defers serialization from 08:20 to
09:10 Taipei; an isolated close process attempts a bounded drain on normal exit.
It caps unique retained CPU backing bytes, does not retain the GPU cache owner,
and records the enqueue result and post-pointer timing.
The private `service_data/tw_score_attribution/v1` vault atomically commits one
receipt per original revision and reuses immutable BASE blobs. Factorized
windows save the small BASE plus exact member proofs, ordered rows and quote
overlays; they do not save a new full Factorized history for every quote.
The writer keeps the small accepted reference pointer by phase, session and
revision independently of successful full-window storage. Capacity admission
remains physical. A transient storage failure keeps the **same immutable**
record under the existing queue and byte budgets for bounded retries; it does
not prevent other writable versions from committing. The study worker may
recover a missing/interrupted header only from an already durable, sealed
original payload and matching original source; it never rebuilds an input from
later observations *under the original capture contract*. An in-memory enqueue is not durable: producer death,
unavailable storage, exhausted queue capacity or an expired retry can still
prevent capture. A missing capture, refused capacity, changed source, missing
baseline or unsupported gradient must not turn into a zero contribution.

### 歷史缺漏回補

找不到原版是回補的起點，不是終點。先保留原始發布及其時鐘，再從該版有證據的
價格、資格、舊版模型與可對齊的日期／欄位建立獨立補建。必須有補建時間與來源指紋；
事後版本不能自稱當時保存。對照完整合格標的的原始分數，分開報告逐位重現、
補建比對一致、補建比對有差、仍待執行。沒有成交或確認不到的數值不冒充原值；
必要時用原模型定義的缺值編碼，並標清它不是行情。未發布的版本沒有原分數可核對，
只能另做明標的研究模擬；不得寫回正式訊號、持倉或帳本。

The one-shot `stockagent-tw-score-attribution` timer template is a separate
operator role. Render `@PRODUCER_RELEASE@` to the verified parent directory of
the active producer receipt before admitting the unit. The worker verifies the
same source mounts (without a credentials mount), Python, checkpoint and device
contract; no implicit CPU model fallback. Its GPU work runs only
from 14:30 to 07:35 Taipei (it must not take over the trading GPU path during
market and preparation hours), keeps a cursor across version packets, and
never responds to web traffic. Each exact replay emits a separate score proof
bound to the input receipt, original score artifact hash, full eligible
Float32 vector and evaluated source identity. No baseline or non-zero target
is needed for this verification. An empty eligible axis is not verified.
Retained 08:30 and 08:45 reference vectors have their own exact-publication
checks; they neither impersonate an opening nor depend on an earlier input
being present. Only a comparable earlier same-phase input can unlock a rank.
Resume unfinished formal opening sessions across a date rollover. A completed
session inventory is only a scheduling hint: changes to captures, inputs,
proofs or the evaluator invalidate it. Give current and retained ranks whole
alternating off-hours quanta so cold setup cannot consume both half-slots.
Only spare verification time may be donated, and only to a bound unfinished
formal head. None of these clocks or hints modifies a signal or ledger.
For acceptance, `scripts/audit_explainability_health.py --verify-published-vectors`
reconciles actual weight members with independent Float32 proofs;
`--reference-mode-readback preopen|futures_preopen|close` checks one real
private browser stock per mode separately from whole-vector verification.
The worker skips heavy startup for an empty vault and
uses one phase-aware agenda for a bounded batch of packets. It computes one shared coalition score vector
per unique scenario per revision and publishes the resulting two group methods
for all verified targets before processing signed IG per target. Low device
memory is handled by host storage/offloading; retain the original full-shape
Factorized scoring kernel. Store results for all eligible nonzero targets as
capacity permits, and report actual coverage/pending rows rather than a
filtered top list. The wide score adjoint may rematerialize the row-local
candle encoder in bounded backward chunks; full-shape native forward and
both original score endpoints still gate IG. Narrow native replacement may
commit one indexed matrix per current close, with exact per-stock digests and
receipt/score/version fences at the owner reader. Old close revisions are not
accessible through this pack. A sealed earlier input used as the comparison
anchor is not a second published close signal. Non-convergent IG does not overwrite valid group
experiments. For sampled SHAP, dispersion is over permutation paths, not a
confidence interval; the game uses a fixed joint historical reference, not a
claim of conditional SHAP or market causality.

The UI requires exact market, symbol, date, stage and published correlation
key, and validates the score and result receipt again. The initial page reads
only small readiness summaries; waterfalls and heatmaps are fetched on
expansion. Raw model input bytes, paths and private receipts are never served.
The stock and macro research pages and their underlying research APIs are personal.
The public and member listeners deny both HTML and data. On the owner listener
the proxy must identify the registered personal WireGuard lane or the explicitly
trusted 21FPenguin LAN. The private proxy sets the full trusted-LAN identity
after matching the real socket subnet; browser forwarding claims do not grant access.
Direct loopback is the host owner's inspection route. Check access before
cache lookup (including HEAD and conditional GET), not by hiding a control.
Missing-input notices are checked in the owner view; the public oracle checks
403 and no-store. Broader dissemination needs a separate source grant and a
new explicit admission decision. The effect of actual publishing, native
pipeline parity, timer adoption and public readback are separate gates.

For an authorized one-session verification, arm
`scripts.audit_tw_score_attribution_opening` before the exchange gate with an
explicit `--session-date` and private `--scope`. A later `--output` run reads
only the journal suffix from that fence; it joins every recorded publication
to its original-input receipt and independent exact-score result. It records
the native opening-to-publication clock separately from the after-pointer
enqueue overhead; day-to-day deltas are observational. With a known historical
missing-original `--public-missing-date`, it also checks that public empty
state and actual owner-only chart samples, if a verified baseline exists.
Use `run_fintech_python -m scripts.audit_tw_score_attribution_phases
--session-date YYYY-MM-DD --opening-report OPENING_RECEIPT --output NEW_RECEIPT`
to report the formal reference heads beside the fenced cash-opening audit.
The latter is optional and is required to count all opening revisions. Compare
publication, durable capture, exact score and methods separately; the audit does
not produce a model result or backfill missing evidence. No provider, paper
journal, model, or service mutation belongs to this audit.

### 個股研究與總體觀察頁

- 個股頁先顯示當日、當階段、該標的的目標和發布證據；「未發布／未核對」不是「已發布但沒選這檔」。逐股票逐版排名依已通過重現的分數頭與 IG 完整有序輸入軸計算。全域名次按貢獻絕對值（同值保留原軸序）；占比的分母是全部特徵的絕對貢獻總和，全零時無定義。搜尋及分類不可改名次。分組 SHAP、替換重算、兩版權重變化都不是逐股的完整特徵排名。背景原版保存須用正式 namespace 的實際磁碟容量檢查測一次；入隊不等於落盤。
- 公司／ETF 原生檔案、收盤價量、模型輸入及分數解釋要分開載入與標示。只投影明列的官方資料與非個人欄位；按交易所及實際報表模板讀原始欄位。財報列報期間不等於單季；報表日期、擷取時鐘與成交時鐘不同。未填、無權限、不適用、真實零值不能互換。本人入口的衍生表分類及全庫來源清冊不是公網資料或特定模型實際使用的完整輸入。
- 總體頁先看每日市場，再看經濟觀測、模型方向分布、本人共用欄位。各指標使用原生期別、單位、來源及截至選日可見的擷取版本；不得將季／月資料攤成每日新值，也不能將模型共識當成全市場漲跌家數。網頁請求不得呼叫供應商、重跑模型或改帳本。
- 非同步排名與資料查詢保留鍵盤、觸控與小螢幕操作。以
  `run_fintech_python -m scripts.verify_tw_research_explorer --base URL --date YYYY-MM-DD --output RECEIPT`
  在有下載器資料的一個確定交易日核對真實讀回；`--owner` 使用本人專用 loopback listener 或經私有 HTTPS 入口實際核對的 owner 身分。測試 fixture 能證明完整排名可操作，不能冒充正式模型歸因。

### 本人研究資料室

- 主題與呈現語意由 `stockagent/live/tw_research_library.py` 登錄。個股與市場共用單頁閱讀、期間選擇、游標和來源註記。主題／階段／歸因方法預設展開；本人可自行收合，資料更新不得重設其選擇。讓視窗內的各分類獨立讀取，不在首頁預載全歷史、所有商品或模型；請求不得觸發模型、下載器或委託。每個來源維持自己的版本、粒度、單位、可用日期與錯誤狀態。
- 原值查詢沿用原表與不可變分區，只接受已登錄資料集、成員、版本、欄位與有限的型別化篩選。不接受路徑、SQL 或任意 URL。來源換版時必須重新選擇，不把新舊頁混接。資料庫中的取得日期、事件日期、當時可知性各自陳述；持有的年份不是每一天皆完整。未驗證的價、容量、Greeks 和貢獻不是零。
- 兩研究頁的歷史期間控制與訊號日期分開。回顧模式用目前可核對的版本；歷史可知模式保留所選觀察日的證據截止，不能用以重寫原版訊號或把事後取得說成當時已知。報告年月／年度與季別按具名來源 ABI 過濾；原收錄日仍可辨認。分批圖、詳細列及全期摘要須各標清範圍；不同標的、單位、多重序列或不明時鐘不得混成價格線。
- 同一報表可以有不同來源歷史。集保官方、FinLab 與 FinMind 分別顯示；期貨按確定標的和到期月，法人按原始股數或金額；未核實的單位不換算。板塊輪動用共同期間報酬，不直接排名不同基期的指數點數。新聞顯示日期、標題、媒體及原文連結；原始正文與敏感技術欄位不經通用欄位查詢發布。
- 08:30、08:45、現股開盤和盤中使用同一已發布版本的身分，不能因為沒出現成交而消失。只有台股盤後收盤參考採用新版取代上一版；期貨夜盤行情不是這項淘汰政策的對象。版本收據能證明曾發布，不能證明原始張量已保存或 SHAP 可計算。

Walk-forward summary visualization rules:

- Do not recreate `walkforward_first_test_year_only.png`; delete stale copies when refreshing artifacts.
- Top-level walk-forward summary plots should include multiple first-test-year views, not only one equity curve.
- First-test-year summary visuals should use only each fold's first test year, even when the fold's test split contains all future years.
- Keep fold-level first-test-year return/risk, turnover, and concentration views visible so strategy behavior can be judged before later test years dominate the picture.
