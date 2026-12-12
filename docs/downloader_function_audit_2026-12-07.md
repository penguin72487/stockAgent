# 永豐、FinLab 與 FinMind 下載器稽核

觀測時區為 Asia/Taipei。這次核對既有來源程式、定時器、帳戶用量、資料收據和實際回讀。面板清冊含來源功能、別名、欄位與衍生資料。歷史缺口、查無資料和已取得的資料各有收據與計數方式。

## 檢查方式

```bash
source scripts/runtime_env.sh
run_fintech_python -m scripts.check_downloader_functions \
  --providers shioaji finlab finmind --run-tests \
  --output-dir artifacts/data_quality/downloader_functions_shioaji_finlab_finmind
```

輸出包含 `endpoints.csv`、`functions.csv`、`owners.csv`、`capabilities.csv`、`readbacks.csv`、`blocked.csv` 及 `provider_observations.json`。實體資料抽樣核對收據、分區主鍵、列數、SHA-256 及適用的資料語意。退出碼 1 代表有驗收失敗，2 代表仍有缺證據、等待或有效範圍內的阻塞。稽核只讀本機，下載仍由原服務持有。

晚間固定程式版本的回歸涵蓋 214 個測試模組，3,843 項全數通過。功能清冊列出 259 個程式和 3,087 筆函式或參數，其中 1,530 筆有實際測試呼叫證據。面板清冊列出 3,322 項含欄位、別名與衍生資料的登錄項目。16 組資料抽樣中的 14 組讀回通過，另兩組仍缺正式美股歷史收據。整體稽核回傳 2，保留實際資料和依賴項的待驗收狀態。後續 ETF 有限派工與財報檔重用另有 215 項及 79 項針對性測試通過。[晚間驗收總表](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/continuation-verified/latest.json) · [端點清冊](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/continuation-verified/runs/20261207T153519337259Z-3051614/endpoints.csv) · [函式清冊](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/continuation-verified/runs/20261207T153519337259Z-3051614/functions.csv)

## 功能、配額與排程

| 來源 | 功能與資料 | 派工方式 |
| --- | --- | --- |
| 永豐 Shioaji | 台股及 ETF 分鐘 K、收據支援的逐筆補缺、由已驗證分鐘彙總日行情、開盤快照。選擇權、期貨及指數 K 棒和歷史逐筆。即時 Tick 與 BidAsk 擷取。正式環境美股分鐘、正規盤衍生日 K 與全時段逐筆分頁。 | 共享滾動 10 秒 50 次、每人 5 個登入及每登入 200 個訂閱。即時行情與當日更新優先。歷史回補共用帳戶流量和登入資源。台股分鐘依證據從 2020-03-02 排程。美股歷史低優先，每小時檢查。 |
| FinLab | 台股、美股及全球市場的日頻、財報、法人與籌碼、ETF、股利等一般表。台股分鐘、台股逐筆、期貨各月份分鐘、落盤與訓練準備。 | 目前帳戶 VIP 實測上限每日 5,000 MB。一般表到期追新及精確插隊優先，餘額先給分鐘，再給逐筆。支援的盤後日期查詢可含首尾 31 曆日。來源尚未發布的分區按實際可用性再查。 |
| FinMind | Free 的台股官方日資料與日曆、補缺與全球市場、Sponsor 的批次全市場、衍生商品、券商分點、逐筆、財報原檔、新聞、公告修正與跨來源對照。 | Sponsor Pro 共享每小時 20,000 次。依各資料發布時段保留配額，已到期追新及必要插隊優先。重用可驗證的全市場、整日檔和長區間查詢。美股歷史分鐘保留最低優先。 |

官方規格與帳戶查詢依據。[永豐 API 使用限制](https://sinotrade.github.io/zh/tutor/limit/) · [永豐美股歷史 API](https://github.com/Sinotrade/Shioaji/blob/master/plugins/shioaji/skills/shioaji/references/MARKET_DATA.md#us-market-data-美股歷史行情與快照) · [FinLab 盤後逐筆與分鐘規格](https://studio.finlab.finance/docs/details/intraday) · [FinMind 定價與配額](https://finmind.github.io/Pricing/) · [FinMind 用量 API](https://finmind.github.io/api_usage_count/)

## 修正與現況

- **永豐台股、期權及指數**。先查可用流量再展開歷史工作。期權與指數先前有兩輪分別花 1,030 秒及 2,312 秒完整掃描收據，兩輪皆未送出行情請求。新版約 15 秒讀到帳戶用量並進入 90% 歷史流量門檻等待，原覆蓋觀測時間和 11,387 次待查數均保留。歷史請求重用前後兩次流量觀測，正式收據區分額度用盡、用量讀取失敗和來源空回。台股分鐘另有一次新版正式運行，約 5 秒讀到 1,939,619,746／2,147,483,648 bytes，使用兩個可用登入席位，送出 0 筆行情請求。最近完成交易日為 12 月 4 日。已驗收的台股分鐘清冊到 12 月 3 日，完整 2,564 檔，另有 87 檔仍有來源缺口、131 檔不在永豐可查契約目錄。[期權與指數收據](../data_tw_shioaji_history/summary.json) · [台股分鐘終端清冊](../data_tw_minute/shioaji_1m/download_summary.json) · [台股分鐘單輪收據](../data_tw_minute/shioaji_1m/latest_run_summary.json)
- **永豐美股**。使用相同歷史登入鎖及正式唯讀連線重測，回覆指向金鑰缺少正式環境權限。已把配額等待、磁碟等待及正式權限拒絕各自留下安全代碼。原小時排程照常核對，尚無正式美股非空分頁。歷史五檔委託簿需要即時擷取；歷史逐筆只有隨成交提供的一檔報價。[正式登入排程收據](../artifacts/data_repair/shioaji_us_history/scheduler.json) · [永豐金鑰與權限](https://sinotrade.github.io/zh/tutor/prepare/token/)
- **FinLab**。寫入等待期間重用近期且收據與排程輸入身分相同的工作量快照，保留原觀測時間。資料、容量放行或重置時鐘變動即恢復完整盤點。兩次重用分別花 1.200 及 1.043 秒 CPU，當輪完整重算花 12.179 秒 CPU。配額每分鐘取樣，本輪還有 4,361.571 MB。主要目錄 1,730 項，含延伸項的工作清冊共 1,742 項。可定量的 33 項估計約 13.4 MB、131 秒有效工時，另有 14 個封鎖項。其中兩個是主要表的來源全空欄位，12 個是港、日、韓、英市場的欄位。分鐘實得 44,200,168 列、435,775 個有收據分區，從 2025-12-30 至 2026-12-03。逐筆實得 197,582,128 列、248,128 個有收據分區，從 2026-05-12 至 2026-11-13。較早上市期間是查詢候選，完整來源歷史和 Tick 完工日仍待證明。[工作量](../artifacts/live/finlab/workload_latest.json) · [帳戶用量](../artifacts/live/finlab/quota_latest.json) · [盤後原生進度](../data_finlab/intraday/market_status.json)
- **FinMind**。Free、Complement、Sponsor 工作卷同時暫緩時，面板保留工作量及有效工時，暫停整體與各待做階段的完工日期。公告服務驗證正式工作卷，原服務已產出 58 個公告修正範圍。可送出行情的三個工作者目前暫緩，官方每小時額度 20,000 次，滾動一小時行情請求數 0。本輪排程有 21 次到期追新、13,578 次核心處理及 15,854,990 次美股分鐘候選。核心的中位有效工時約 109 分鐘。全域最快情境約 41.6 天有效工時，包含低優先的美股分鐘搜尋。帳戶曾對全市場單日及單檔跨日的批次形狀回覆拒絕，現用單檔單日及已驗證的增量。實際完工日取決於寫入空間與查詢可得性。[FinMind 原估時收據](../data_finmind/eta_status.json) · [帳戶用量](../data_finmind/account_status.json) · [批次查詢實測](finmind_reliability_2026-12-02.md)

FinLab 與 FinMind 使用同一 E 工作卷。正式檢查距 96 GiB 門檻約 24 MiB，原清理服務本輪可回收量為零。獨立核對原生 VHD 實際配置、Windows 可用量和完整配置後的 64 GiB 實體保留，額外可擴上限約 485 MiB。兩家持續自動重驗容量，放行後依原優先序續跑。

清冊仍列出永豐美股分鐘和逐筆兩個權限阻塞。台股分鐘研究表等待最新來源，Top‑200 HFT 衍生資料待稽核。台灣指數期貨及選擇權各有來源收據，兩者的全量跨來源分鐘合併版本仍缺自動更新與完整驗收。[待處理範圍](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/stable/runs/20261206T175631084830Z-3793364/blocked.csv)

## 成交量交叉驗證

12 月 3 日原比對的 2,418 個共同商品日期，收盤價有 0 筆超出比對門檻，成交量初見 966 筆差異。櫃買的 949 筆差異全數對上官方分開列出的三類交易。以個別收盤價固定的盤後定價成交量加上盤中零股、盤後零股與原收盤報表。盤後定價量以官方成交金額除以價格得到整數股數，並核對原報表的成交張數。上市的 17 筆差異則逐一對上證交所單一證券和股票組合鉅額成交。兩來源的原始股數皆保留。這項驗證適用於該交易日與此次核對範圍。[櫃買逐項核對](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/tpex_volume_scope_reconciliation.json) · [上市逐項核對](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/twse_block_volume_reconciliation.json) · [櫃買盤後定價](https://www.tpex.org.tw/zh-tw/mainboard/trading/info/post.html) · [櫃買盤中零股](https://www.tpex.org.tw/zh-tw/mainboard/trading/info/odd-lot/pricing.html) · [櫃買盤後零股](https://www.tpex.org.tw/zh-tw/mainboard/trading/info/odd-lot/post-pricing/day.html) · [證交所鉅額成交](https://www.twse.com.tw/zh/trading/block/bfiauu.html)

## 12 月 7 日晚間複驗

吞吐量以原來源實發請求和驗收收據計算。可派工量同時受帳戶流量、連線數、交易時窗、工作卷及實體背書空間限制。讀取已驗收前段、合併合法查詢和重用來源物件可以減少重複耗用。每項狀態保留當次觀測的日期，耗時估算區分有效工時與包含等待的日曆時間。

- **永豐**。12 月 7 日盤後 14 分鐘內實發 1,140 次台股分鐘請求，約每秒 1.41 次，全部重查 12 月 1 日至 7 日。以現有本機收據重驗的 12 個例子均可保留合格前段，讓新請求只查延長日期。前段需核對來源、商品、契約單位、版本、交易日期及檔案 SHA，缺口或變更會走原修復路徑。已完成的分段共用驗證結果，流量已達門檻或用量未知的空回不會留下終端證據。該輪 1,332 檔已查，1,217 檔結案、43 檔有來源缺口、72 檔契約無法查。期權與指數目前等待即時行情釋放連線。美股正式唯讀登入最近一次已知權限拒絕為 12 月 7 日 07:05，下一個既有回補時窗為 12 月 8 日約 05:00，仍由原排程重驗連線、額度和權限。下一次真實登入結果會獨立寫入權限收據，供後續面板讀回。[單輪分鐘收據](../data_tw_minute/shioaji_1m/latest_run_summary.json) · [期權與指數排程](../artifacts/data_repair/shioaji_historical_market_data/scheduler.json) · [美股排程](../artifacts/data_repair/shioaji_us_history/scheduler.json)
- **FinLab**。同一帳戶鎖新增已登錄股票分鐘的有限交接。先清空到期市場價格與精確登錄的一般表，再於一般歷史表之間讓已登錄股票分鐘執行一批。每批後回到一般表，繼續核對日期、配額、開盤與工作卷。一般工作達到原容量保留線後，既有有限通道通過自己的容量核對。實際完成 10 檔的 12 月 7 日分鐘分區，逐檔驗收共 1,487 列。00708L 原被股票清冊排除，現用官方 ETF 證券代號和該交易日的官方日資料核定精確查詢範圍。此分區已有 229 列。23:56 配額用量為 2,187.841／5,000 MB，最近清冊有 1,086 個可定量工作，估計 4,516,958,162 bytes、約 63 分鐘有效工時。一般工作仍等容量放行。面板顯示工作卷等待且保留觀測異常提示，公網頁面已用同期真實狀態回應讀回。14 項來源欄位問題仍單列。批量分鐘優先於逐筆，既有樣本尚不足以估出完整分鐘和逐筆歷史的完工時刻。[十檔分鐘讀回](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/continuation/finlab_exact_minute_readback_20261207.json) · [FinLab 工作量](../artifacts/live/finlab/workload_latest.json) · [FinLab 配額](../artifacts/live/finlab/quota_latest.json)
- **FinMind**。台股分鐘全市場分區 `TaiwanStockKBar / 2026-12-07` 已獨立核對 201,893 列、來源日期及 Parquet SHA。財報原檔 192,508 個候選全部完成首次查詢，其中 129,434 個本機有原檔，63,074 個回報來源未提供。晚間核心佇列主要是到期的財報修訂複查。SponsorPro 的既有共用節拍為每 0.18 秒一個請求時槽，23:45 滾動 60 分鐘實發 19,426 次。健康檢查用與下載器相同的容量規則分類，量測尚在進行時顯示等待，確認觸底與逾時則保留故障訊號。未改檔的財報條件回應只驗一次原檔內容，回應時重驗 inode、大小與時間世代。15,190,763-byte 真實原檔的暖快取測試由中位 29.31 ms 降至 12.59 ms，這是本機讀取時間。長駐 Sponsor 工作程序的新版原檔程式仍待安全的生命週期切換。[FinMind 工作量](../data_finmind/eta_status.json) · [財報原檔本機實測](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/continuation/finmind_report_sha_abba.json)

FinMind 23:55 的核心可排歷史工作量已降到零，約 1,576 萬次剩餘工作以最低優先的美股分鐘候選為主。23:55 的本機滾動觀測是 20,408 次請求，23:56 官方帳戶快照是 15,680／20,000。兩者各有自己的計數範圍與觀測時點。完整預測的模型最快與中間分別約為 54 和 115 天有效工時，日曆時間取決於工作卷、來源及逐日新增負載。[FinMind 分階段估時](../data_finmind/eta_status.json) · [FinMind 帳戶觀測](../data_finmind/account_status.json)

新增唯讀 `stockagent-downloader-function-audit.timer`，台北時間每天 05:15 與 15:10 核對三家清冊、排程、配額及樣本檔案。已由正式服務執行首輪。8 項列在阻塞清冊中，4 項是清冊參考，2 項為待來源驗收的台股分鐘研究與 Top‑200 HFT 衍生資料，另 2 項為缺整體驗收的台灣指數期貨和選擇權跨來源分鐘合併。永豐美股的兩組資料仍待首次非空讀回。容量回收服務完成檢查，本輪可安全回收 0 bytes。FinLab 原排程會重驗容量後續跑。[定時稽核](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/scheduled/latest.json) · [本輪阻塞清冊](../artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/scheduled/runs/20261207T154201980469Z-3115941/blocked.csv)
