# 下載器清點與停用紀錄

2026-11-24 台北時間。先看實際能取得的資料、是否有其他來源負責相同範圍、現行帳號可用範圍，以及最近的來源收據。相同標的仍須核對交易所、資料粒度和調整方式，才能判定是否重複。

## 清冊

| 清單 | 可核對的內容 |
| --- | --- |
| [程式清冊](../artifacts/data_quality/downloader_lifecycle_2026-11-24/programs/downloader_inventory.csv) | Python 入口、共用模組、是否有網路操作、已安裝服務引用和靜態檢查。服務引用包含間接引用。 |
| [下載候選入口](../artifacts/data_quality/downloader_lifecycle_2026-11-24/runtime/collector_program_candidates.csv) | Python、Shell、PowerShell 及其資料根。含手動工具和共用程式。 |
| [逐來源、逐資料集](../artifacts/data_quality/downloader_lifecycle_2026-11-24/sources/data_inventory.csv) | 端點、首末資料日、筆數口徑、排程、最近收據、狀態與阻塞。目錄、實體庫存和工作項各自可查。 |
| [API 與憑證存在狀態](../artifacts/data_quality/downloader_lifecycle_2026-11-24/sources/api_inventory.csv) | 45 個登錄項，28 已設定、16 缺設定、1 部分設定。方案和實際端點權限另由正式工作收據確認。 |
| [服務與排程](../artifacts/data_quality/downloader_lifecycle_2026-11-24/runtime/service_units.csv) · [限流規則](../artifacts/data_quality/downloader_lifecycle_2026-11-24/runtime/rate_limit_buckets.csv) · [資料根](../artifacts/data_quality/downloader_lifecycle_2026-11-24/runtime/data_roots.csv) | 已安裝單元、下次觸發、共享額度的規則及 33 個資料根。每份匯出帶有觀測時間。 |

程式清冊檢查 407 支 Python 入口與共用模組。其中 68 支有網路操作，57 支由已安裝服務直接或間接引用。另有 166 個跨語言入口候選，監控清冊 2,773 筆資料登錄。這些分母會重疊。靜態提示中的 FinMind Sponsor、期貨補缺和 TWSE／TPEx 復牌資料已確認接到共用限流，MOF 已有原始 SHA 與狀態檔，固定版本工具下載屬部署。期交所大額交易明細目前為有界手動入口，未放進持續循環。

## 保留的下載器

| 執行者 | 仍有用的資料 | 本輪觀測 |
| --- | --- | --- |
| TWSE／TPEx／MOPS／TDCC | 台股日行情、交易日、法人、融資券、公司事件、財報原件、股權分布 | 官方來源為主，FinLab／FinMind／TEJ 補缺或對照。依各發布事件及專用收據追新。 |
| TAIFEX | 期貨、選擇權日報、契約、結算、成交明細、公告、保證金與部位規則 | 日報和公告各有執行者。公告文件取得及部分歷史規則解析仍有缺口。 |
| 永豐 Shioaji | 台股分鐘、可取得的期貨／選擇權歷史、券商行情串流 | 主執行者與帳號額度共用。台股行情、歷史回補和交易服務各有自己的驗收。 |
| FinLab VIP | 台股寬表、財務和籌碼特徵、股票及期貨分鐘 | 一般表持續追新。到期必要資料優先，再用可分配額度取得分鐘，tick 最後。配額快照維持每分鐘。 |
| FinMind Sponsor／免費 | 全市場日期分區、台股早期與下市補缺、期權、財報、跨市場日線與新聞 | 三個 owner 共用帳號，11/24 13:08 滾動一小時 16,996／20,000 次。美股分鐘歷史維持最低優先。 |
| TEJ Smart Wizard | 其他來源缺的欄位、罕見早期表格、精確需求查詢 | 原桌面排程仍在執行，部分準備步驟進入復原或重試。目錄可讀回 255 表、45,826 欄，下載完成度以查詢收據為準。 |
| TEJ 試用 API | 試用資料庫可直接下載的表格，與 Smart Wizard 分工 | 本輪帳號已用滿 50,000／50,000 列，只用 93／500 次呼叫。等待列數額度重置。 |
| Yahoo Finance／Frankfurter | 美股等日行情、外匯日行情、官方參考匯率 | 日行情及參考匯率用途保留。Yahoo 部分代號與歷史檔仍有失敗，幣價分鐘由交易所來源負責。 |
| Binance／OKX／Bybit | 各交易所 1m K 線、以本地分鐘資料建日線、原頻率的費率／OI 等特徵 | 11/24 約 13:05–13:07 的 1m 追新收據分別為 OKX 546、Binance 578、Bybit 924 個 updated。歷史缺口與日線投影另看各自收據。 |
| Binance 公開封存 | 交易所可提供的歷史壓縮原件 | 用於歷史缺口與整批下載，共用同一交易所來源身分。 |
| SEC／ETF 發行商 | 申報、基金持倉、NAV、市價與歷史資料 | 第二次實跑 47 個完整、1 個部分可得、0 個解析失敗。Bitwise 新頁面取得圖表和持倉，結構化儲備快照待來源補證。 |
| OpenBB／FRED／EIA／BLS／CFTC／IMF／OECD 等 | 總體、能源、跨國經濟、部位資料及公開資料的補充端點 | 依實際原始供應商分配帳號與額度。OpenBB 原檔仍有當日成功收據，L1 投影另有資料庫身分問題。 |
| 公開經濟資料與有 key 的公開目錄 | BEA、Census、NOAA、FIRMS、CWA、MOENV、Finnhub 等的目錄、快照與個別已接入歷史 | 目錄與目前快照有各自收據。全球逐站或全部年份仍是額外的取得範圍。 |
| 公開加密補充資料／Coin Metrics／Dune | DefiLlama、穩定幣、鏈上統計、鏈上專題 | 18 個公開補充端點本輪成功。Coin Metrics 保留免費鏈上指標，Dune 依既有帳號 credits 與查詢權限派工。 |
| 新聞全文及 FinMind 新聞 | 標題、發布時間、網址及可取得的內文 | 全文 owner 本輪仍有新收據。內文與標題的下載分開，既有約 395 萬篇有內文。 |

## 已停用、隨需和等候條件的來源

- **Pepperstone 已退出自動排程。** 這個入口按 Pepperstone 清單重抓 Yahoo 行情。原 06:30 批次最後一次該步驟耗時 110 秒，包含 72 個摘要項。所有定時入口已移除，面板現列為 Yahoo 歷史封存。保留既有檔案、收據、手動入口及冷庫版本供回讀。
- **Intrinio 的正式資料、Benzinga 的授權 Stock News API** 維持未排程。本機缺憑證，OpenBB 已有入口守門。Intrinio 有有限 sandbox 及試用，Benzinga 產品線另有免費 RSS。[Intrinio 官方方案](https://intrinio.com/pricing) · [Intrinio Sandbox](https://product.intrinio.com/developer-sandbox) · [Benzinga Stock News API](https://www.benzinga.com/apis/cloud-product/stock-market-news-api)
- **Alpaca Basic、EODHD Free** 有可免費使用的範圍，列為候選。Alpaca 目前缺憑證且定時全市場入口關閉。EODHD 已有憑證，免費常態每日 20 點，主要是最近一年日線、拆股與股息，正式付費全集未驗證。優先保留能填上獨特缺口的範圍。[Alpaca 方案](https://docs.alpaca.markets/us/v1.1/docs/about-market-data-api) · [EODHD 方案](https://eodhd.com/help/plans)
- **中央社** 依先前指示暫緩。**Stooq、GDELT、NOAA 全球逐站與其他免費憑證候選** 保留清冊，未啟動的項目退出公開補充資料正在下載的分母。**額外交易所和加密 tick／L2** 維持先前指定的暫緩範圍。

## 修正及驗收

| 問題 | 修正與證據 |
| --- | --- |
| 公開補充與 ETF 排程一啟動就匯入失敗 | 修復直接執行入口的模組路徑，在來源工作根容量核對後發出請求。公開補充原 owner 18／18 成功，新增 448,502 列，完整一輪 58.83 秒。收據改封存實際使用的增量版本，獨立驗證 43,725,431 列的版本與分片，保留原收據。ETF 實跑 83 個請求，47 個來源完整及 1 個部分可得。[公開補充回讀](../artifacts/data_quality/downloader_lifecycle_2026-11-24/free-public-exact-readback.json) |
| Bitwise 舊 HTML 資料欄消失 | 接上新版官方頁嵌入的基金資料，保留舊頁格式。原頁回讀 1,438 筆基金數值與 1 組持倉，圖表日期從 2024-01-10 到 2026-11-20。新版頁面的儲備證據仍標為部分可得。[Bitwise 官方基金頁](https://www.bitwiseetfs.com/single-asset/bitb) |
| 主計總處與央行三個增量封存被誤判 SHA 不符 | 稽核以同一份封存版本查明資料、SHA、分片及原件。正式三套資料回讀 655／319／324 個發布，維持既有 CBC 貨幣數值歷史缺口。 |
| Bybit 三個標的 1m 追新卡在兩層資料的交界 | 驗證增量暫存層的每個缺口是否由同標的基底覆蓋，保留已取得的分鐘。CVCUSDT、CYSUSDT、DATAUSDT 各核對實際 8 筆，原定時器下一次 924／924 updated。 |
| OKX／Binance 日線投影遇上同來源分鐘鎖 | 日線投影繼承背景排程的等待上限並在原檔案鎖排隊，讀取增量版本的實體時鐘。日線新版需要下一次正式排程收據。 |
| Coin Metrics 增量檔移走舊單檔後重新從頭查 | 以原生增量版本的最後觀測日規劃，按資產分組處理，每個資產獨立保留成功與失敗，先核實來源工作根餘裕。11/24 06:47 批次的 289 個失敗為寫入容量守門，修正後批次 13:22 已處理 709／3,557 個資產。執行取樣顯示四個 worker 主要在讀舊版本及重寫。後續對已證實單調的新觀測追加分片，同一時鐘的修訂沿用逐鍵合併。隔離案例以 196,610 列追加 16 列，三組等值讀回的中位耗時為 0.850 → 0.019 秒。這段加速將由下一輪程序載入。 |
| TEJ 面板查詢逾時 | 原查詢逐筆查大型任務表排除增量項。改先找增量項的 rowid，主查詢仍走覆蓋索引。現場兩輪完整狀態讀回 1.32、1.20 秒，保留 2 秒讀取上限。已啟用的 Smart Wizard 排程有獨立狀態，純目錄回退顯示未知。 |
| FinLab 配額讀到但面板快照偶爾遭終止 | 保留每分鐘取樣，已安裝快照服務的啟動上限從 30 調到 55 秒。12:59–13:17 有 19 次正式樣本，逾時 0 次。 |
| OpenBB L1 遇到重啟後 ext4 裝置號變動 | 同一掛載 UUID、資料庫 inode 與建立時間，覆核既有完成收據、來源 schema、觸發器、私有索引雜湊及 9,788 筆連續日誌。在原 L1 鎖下修正三份裝置身分，獨立連線讀回相符。等待原排程的下一份發布收據。[修復證據](../artifacts/data_quality/downloader_lifecycle_2026-11-24/openbb-device-rebound.json) |

FinLab 13:17 工作量快照記錄，一般追新已查核 1,526 鍵，待處理 178 鍵、估計約 1.35 GB。這批一般追新快速約 13:42、參考約 13:51、較慢可能到 11/26 09:51。兩個來源空值／阻塞另列，沒有完成時間。分鐘優先範圍完成一個有限檢查批次，6 次嘗試尚未取得成功收據。全市場 tick 未有可驗證的工作分母與吞吐量。

## 晚間續修與驗收

以下日期及排程使用台北時間，交易所日線資料日期使用 UTC。

| 來源 | 驗收與剩餘事項 |
| --- | --- |
| OpenBB L1 | 正式收據為 7,341,255 檔、340,658,763 列，待壓實與失敗分段均為 0。回讀 67 個端點狀態、66 個查詢視圖與 3 組實際資料。FRED 寬表仍待長表正規化。[壓實回讀](../artifacts/operations/downloader_recovery_2026-11-24/openbb-l1-readback.json) |
| Coin Metrics | 3,557／3,557 資產更新，實存 3,237,880 列，本輪新觀測 2,857 列。核對完整資產報表與 6 組原生資產資料。[回讀](../artifacts/operations/downloader_recovery_2026-11-24/coinmetrics-readback.json) |
| Binance、OKX、Bybit | 修復增量版本名稱被誤用為標的名稱的問題，逐標的重新發布。固定基底與尾端版本後釋放分鐘寫入鎖，日線讀取同一組封存版本。三所共回讀 1,483,564 根日線，最新到 11/23 UTC，投影使用 0 次 API。新日線排程每日 08:10，現行 1m 追新及每週歷史重核照常。[三所日線](../artifacts/operations/downloader_recovery_2026-11-24/cex-daily-readback.json) |
| TEJ | 原 Smart Wizard 排程已取得一張 519,103 個標籤的大型選擇權目錄，獨立核對完整目錄。後續仍需精確契約範圍與行情收據。試用 API 的 50,000 列日上限已用滿，同日有官方滿額證據時省去重複查配額。[TEJ 目錄回讀](../artifacts/operations/downloader_recovery_2026-11-24/tej-option-axis-readback.json) |
| Yahoo | 依單次日線範圍限制切分舊歷史，重試沿用該輪已成功的時間段。面板改讀當日日更新收據，其中有 10 個失敗項目。來源取樣回 429，正式歷史修正待下一次原排程驗收。17 個舊毀損檔保留既有 404 和備份核對證據。 |
| TAIFEX | 43 個反覆失敗的舊網址全部重新核對並由官方確認無檔，現列定期複查。公告與附件原文 13,453／13,496 份。另有 4,316 個解析缺口，涵蓋待 OCR 及其他舊格式。現行主歷史仍由獨立的官方資料服務更新。[公告與保證金歷史查詢](https://www.taifex.com.tw/cht/9/tradersQAClearing) |
| MOI | 60／60 批已完成 v4 正規化，全部檢查原 ZIP 雜湊。共 28,873,609 列，包含主表與明細。沿用 6,411 份已驗證且內容相同的子表，源站請求 0 次。243 列格式異常、326 筆無效日期保留原值供追查。當期批次按每月 1、11、21 日檢查。[本機回讀](../artifacts/operations/downloader_recovery_2026-11-24/moi-readback.json) [內政部發布日曆](https://lvr.land.moi.gov.tw/jsp/index.jsp) |
| Dune | 已修正分區右界比對、執行識別碼重用及不確定 POST 的重送。三組長期查詢有 34／100 個分區，HTTP 402 信用額度仍是外部閘門。免費 DefiLlama 的供應快照與 DEX 彙總持續可用，維持各自的來源定義。[Dune 方案](https://dune.com/pricing) [DefiLlama 定義](https://docs.llama.fi/analysts/data-definitions) |

Binance、OKX、Bybit 在 11/23 UTC 各有 578、546、924 個標的有日線。OKX 當日無日線的 6 個標的中，4 個在 11/24 新上市，ICX 與 RVN 已下市。Bybit 3 個標的在 11/23 10:30 UTC 才上市，其中 SMTC 的官方分鐘序列從 10:31 開始。保留各標的的實際分鐘覆蓋率。[OKX 新上市](https://www.okx.com/help/okx-to-list-tradfi-perpetual-futures-for-agpu-djt-kweb-and-amdl) [OKX ICX 下市](https://www.okx.com/en-us/help/okx-to-delist-perpetual-futures-for-icxusdt) [OKX RVN 下市](https://www.okx.com/fr-fr/help/okx-to-delist-perpetual-futures-for-rvnusdt) [Bybit 新上市](https://announcements.bybit.com/en/?category=new_crypto) [SMTC 原來源回讀](../artifacts/operations/downloader_recovery_2026-11-24/bybit-smtc-opening-readback.json)

本輪首個日線投影曾沿用長時間分鐘來源鎖，產生了以版本雜湊命名的輸出。已停止那批本機投影，保留其既有證據。修正後逐一回讀正式名稱及所有日線分片，並用 BTC 三所實測核對可重用的來源同一性證明與完全相同的日線值。[單標的讀取比較](../artifacts/operations/downloader_recovery_2026-11-24/daily-read-benchmark.json)

來源索引繁忙時，網站快照為索引等待設定 20 秒預算。下載進度及 ETA 仍按原收據發布，檔案與粒度統計保留上次查驗的版本及時間。待索引恢復即可照原流程驗證檔案、發布特徵及提交事件進度。

正式日線服務於 19:35:38 開始、19:40:13 成功結束，三家各自在取得分鐘來源版本後耗時 40.35、40.78、54.03 秒。原分鐘追新仍照常排程，取得同一來源鎖分別等待 164.23、97.97、211.95 秒。整輪使用 0 次 API。下一次計時器觸發為 11/25 08:10。[服務及計時器收據](../artifacts/operations/downloader_recovery_2026-11-24/daily-timer-acceptance.json)

## FRED 長表、掃描公告和來源缺口

OpenBB FRED 正式視圖為 `openbb_l1_economy_fred_series`，位於
`data_openBB/openbb_l1.duckdb`。每列使用原資料的 `_scope_key` 選擇系列值，
保留原始擷取時間、查詢、分段與列序。欄位為
`series_id`、`observation_date`、`value`、`retrieved_at`、`query_json`、
`source_segment_id`、`source_row`、`source_revision`。原始觀測日期與擷取時間性質不同。
舊查詢回傳的是當時擷取的值，其歷史修訂與發布可用性需原生 FRED／ALFRED 證據。
[FRED 即時期間說明](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html)

```sql
SELECT observation_date, value, retrieved_at
FROM openbb_l1_economy_fred_series
WHERE series_id = 'UNRATE'
ORDER BY observation_date, retrieved_at;
```

全量轉換耗時約 20 分 16 秒。103,223 個原 L1 分段轉為 473 個同欄位
Parquet 分片，保留 114,336,137 列及 835,535 個系列，觀測日期從
2000-01-01 到 2026-07-18。逐檔核對輸出 SHA，再用原分段比對日期、擷取時間、
查詢與浮點值。20:28 正式 L1 收據顯示 67 個視圖皆已發布。
後續原 L1 排程保留未變的分片，依有效來源版本選取列。
發布曾因新讀者誤拒長駐索引版本而失敗，已核對舊版本與新版本的差異僅在讀取端的
逾時設定，將該精確版本登錄為相容，原索引程序持續運作。
[長表原值回讀](../artifacts/operations/downloader_recovery_2026-11-24/fred-long-independent-readback.json)
[正式 DuckDB 回讀](../artifacts/operations/downloader_recovery_2026-11-24/fred-long-catalog-readback.json)

期交所待 OCR 有 4,187 個網址，對應 4,053 份原 PDF、15,202 頁。比對歷史
文字與收據後，已在首次缺頁專跑前採用 14,431 頁。完整頁面及仍需辨識的清單
由同一份內容雜湊綁定。OCR 文字供查閱與後續數字核對。
20:56 已跑完首輪的 771 頁。新增認列 416 頁，合計 14,847／15,202 頁、
3,871／4,053 份 PDF。剩餘 355 頁的原圖雜湊逐頁核對。
其中 350 頁縮圖的灰度低於 220 的像素少於 0.1%。
342 頁無辨識文字，13 頁只有未達可採信條件的輸出。保留原圖供人讀或比對清楚原件。
[OCR 進度](../artifacts/ocr/taifex_rule_ocr_reconciled_v1/progress.json)
[來源頁面索引](../artifacts/ocr/taifex_rule_ocr_reconciled_v1/manifest.json)
[未辨識頁面原圖稽核](../artifacts/ocr/taifex_rule_ocr_reconciled_v1/unreadable_raster_audit.json)

TEJ 的 1–11 月清冊以交易所保留日檔和 Smart Wizard 的選單快照核對，
涵蓋 208 個交易日、239,371 個唯一契約日。已啟動的 9 月 20 日先排，
保留日檔內的 11 月 10 日、10 月 19 日接續，其後為 1–8 月 159 日。
9/30 的原生日期和 1,142 個契約均已核對，首日登記 18 個行情查詢批次。
各日行情的驗收使用原生結果與收據，面板另顯示同一佇列的已存批次、來源空回和可觀測重試時點。
[TEJ 候選來源](../artifacts/markets/tej_options_20261124_v1/official_candidates.json)
[批次進度](../artifacts/markets/tej_options_20261124_v1/batch_progress.json)
[接續月份工作清單](../artifacts/markets/tej_options_20261124_v1/retained_month_backlog.json)

Yahoo 壞檔清冊的 17 個代號均已核對，13 個取得 2,296 根獨立交易池美元日線。
池地址、代幣合約及 UTC 日界都保留。MOLTEN、SMS、MORK 仍缺可確認的
Yahoo 對應身分，MMAI 未找到符合身分且有資料的池。較早兩筆試查回傳 401。
[替代資料收據](../data_crypto_historical_public/recovery/yahoo_pool_daily/progress.json)
[CoinGecko 池日線定義](https://docs.coingecko.com/reference/pool-ohlcv-contract-address)

Dune 缺口內的 Ethereum USDC 先用公共 RPC 核對 2024-01-02 的 625 個 Transfer 事件。
Etherscan 免費索引在同一區間一次傳回相同的 625 個事件。歷史下載逐日核對 UTC 日界、
最終確認區塊及原合約總供應量。2024-02-18 的索引合併條件額外包含一個非 Transfer 事件，
已改用明確的雙條件分流，從第 49 個日期續跑，保留前 48 日。
Dune 的美元估值、跨鏈、地址標籤與逐筆 DEX 分類仍有缺口。
21:09 完成第一季 91／91 日，52,903 個事件、182 列日彙總，獨立回讀 1,243 個證據指標。
早期 `finalized` 查詢曾共用檔名。已用原區塊號取回三份完全相同的位元組並核對原 SHA，
後續移動區塊標籤以內容雜湊保存。原日收據及 Parquet 原值保持可驗證。

舊歷史從鏈上驗證的合約部署日 2018-08-03 起，回補到 2026-11-23 UTC。
沿用 Dune 已存的 31 日，待取得或驗收的分母為 3,004 日，第一季的 91 日計入已驗收。
本地索引證據新增檔使用 gzip，已驗收日期依收據及 Parquet 雜湊跳過。
[索引對原鏈逐筆比對](../artifacts/operations/downloader_recovery_2026-11-24/dune-etherscan-parity-probe.json)
[原鏈驗收](../data_crypto_historical_public/recovery/ethereum_usdc_issuance/receipts/2024-01-02.json)
[第一季獨立回讀](../artifacts/operations/downloader_recovery_2026-11-24/dune-2024q1-independent-readback.json)
[全期回補進度](../data_crypto_historical_public/recovery/ethereum_usdc_issuance/range_progress.json)
[Circle 合約清冊](https://developers.circle.com/stablecoins/usdc-contract-addresses)
[Etherscan 事件查詢](https://docs.etherscan.io/api-reference/endpoint/getlogs-topics)

全資料面板與各來源頁保留受阻項目的可驗證進度比例；「已完成本批」表示本輪固定範圍收據已驗收。
FRED、期交所、TEJ、Yahoo 和 Dune 的來源頁在桌面及手機均完成實際渲染回讀。
[面板瀏覽器驗收](../artifacts/operations/downloader_recovery_2026-11-24/recovery-browser-readback.json)
