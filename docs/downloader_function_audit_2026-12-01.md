# 下載器功能清冊與驗收

這份清冊回答三個問題：每個來源由誰抓、哪些能力已經測過，以及今天能否從下載收據讀回資料。統計以台北時間 2026 年 12 月 1 日的執行環境為準。正式下載器繼續使用原帳號、配額、佇列與寫入鎖。

## 查清冊

| 想查的問題 | 證據 |
| --- | --- |
| 各資料的來源、最早／最新資料、筆數、頻率、主要／次要執行者、查詢配額與下次派工 | [全來源清冊](../artifacts/data_quality/downloader_function_audit_2026-12-01/sources/data_inventory.csv) |
| 哪些 API 有設定、對應哪些環境變數、哪些權限已驗證 | [API 清冊](../artifacts/data_quality/downloader_function_audit_2026-12-01/sources/api_inventory.csv) |
| 哪些程式讀網路、寫資料、引用了哪些服務 | [程式與排程對照](../artifacts/data_quality/downloader_function_audit_2026-12-01/programs/downloader_inventory.csv) |
| 原始碼有哪些函式、方法、CLI 選項，本輪有沒有觀察到 Python 呼叫 | [逐項功能](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/functions.csv) |
| 從發現標的、追新到儲存、冷庫發布與面板的行為測試 | [16 組能力](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/capabilities.csv) |
| 哪些來源需要處理、為什麼、是否已有資料 | [逐項原因](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/blocked.csv) |
| 核對哪些實存資料，讀了多少列、哪份收據或哪個內容雜湊 | [17 個讀回樣本](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/readbacks.csv) |

23:34 完成的檢查有 **4,396 筆登錄、164 個供應商顯示名稱、45 筆憑證設定、33 個宣告的資料根目錄、64 筆速率限制政策**。同一份底層資料可能另有帳號項、彙整或參照列。清冊保留每筆的用途和分母，計算資料量時應依資料集及其粒度查詢。

程式清冊包含宣告的資料集執行者、下載套件模組和按名稱找到的候選程式。這輪掃到 497 個程式檔、9,175 筆函式／類別／選項。58 個測試模組共 **2,625 項通過**。在測試主程序中觀察到 2,372 個 Python 函式或方法執行，另有 4,872 個沒有觀察到呼叫。其餘 1,931 個為類別、命令列選項或未插樁的跨程序項目。各欄保留實際量測範圍。[執行摘要](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/summary.json)

## FinMind 方案到期與續費

三個執行者共用官方帳號觀測、流量帳和限速器。Free 或 Backer 憑證只會啟用可用端點。Sponsor 常駐程序會保留最後的成功收據並等待新權限，其他有權限的來源可以繼續下載。憑證無法驗證時，補缺工作等待帳號重查。排程會在後續週期重新讀取憑證。

升級時先切換為該方案支援的查詢粒度，再由原執行者的 SQLite 交易重新排入權限受拒的工作。狀態變更與會員等級觀測一起提交。已完成、來源明示空回、已淘汰的舊查詢粒度、請求參數錯誤保留原狀。既有佇列首次收到已驗證付費身分時會核對一次舊拒絕紀錄，同一等級的後續取樣不會反覆重排。

21:45 官方帳號重查回報 **SponsorPro、20,000 次／小時**。恢復後，Sponsor 的可轉債賣回條款分區有 58 列，Complement 的 00660 券商集中度有 1,311 列。兩者已從主鍵找到原始收據，重新驗證 Parquet 列數、檔案大小與 SHA-256。升級前的 450,896 筆受拒佇列記錄包含可由全市場日檔取代的舊逐檔查詢，因此不能拿這個數字當作要補打的 HTTP 次數。[續費後資料收據](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-renewal-receipts.json)

面板顯示官方額度及觀測時刻。免費方案、已驗證的空回、暫等實體容量量測和實際容量不足分別呈現。正式網頁服務有固定版本，本次以原版本為基礎，只部署會員等級與容量狀態所需的變更。[網頁版本](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-gateway-release.json) · [對外 API 讀回](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-public-readback.json)

22:27 從正式 SQLite 佇列讀回，7 類資料已切換到全市場日檔，Complement 重新排入 428 筆權限暫停工作，非年度分區剩餘權限拒絕 0 筆。Sponsor 自己的佇列當時無須重開權限失敗。22:29 以 1,440 與 390 像素兩種寬度打開公開頁的「請求額度」，兩者均顯示 SponsorPro，沒有頁面 JavaScript 錯誤或瀏覽器直接呼叫 FinMind 的請求。[佇列轉換](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-verified-queue-transition.json) · [瀏覽器驗收](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-browser/renewal.json)

另外執行了全部 `test/test_finmind_*.py`。第一次找出九項失敗，其中有當期批量建單漏用現貨休市證據，也有驗證程式仍直接把增量清單當成 Parquet。修復後 **1,578 項全部通過**。日期測試同時涵蓋現貨休市、期貨夜盤、最新全市場優先和每個中間交易日的歷史游標。這組測試與全來源測試有重疊。[FinMind 完整測試報告](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-all-verified.xml)

全市場日檔涵蓋股票 K 棒、股票逐筆、期貨 K 棒、期貨逐筆、選擇權逐筆、股票券商買賣日報與權證券商買賣日報。原始資料識別碼分別為 `TaiwanStockKBar`、`TaiwanStockPriceTick`、`TaiwanFuturesKBar`、`TaiwanFuturesTick`、`TaiwanOptionTick`、`TaiwanStockTradingDailyReport`、`TaiwanStockWarrantTradingDailyReport`。日檔描述每次請求的涵蓋範圍；檔內 K 棒或逐筆記錄仍保有原始粒度。

23:35 的官方流量取樣為 **3,433／20,000 次**。三支原服務本次啟動後均為零次自動重啟。免費追新已完成當期工作，補缺服務剛寫入日本股票 3636.T 的 4,225 筆。Sponsor 遇到本機容量取樣過期時會等待新的實測值並繼續派工。公開頁已用桌機、平板與手機三種寬度驗收。[執行者與流量讀回](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-live-acceptance.json) · [公開頁驗收](../artifacts/data_quality/downloader_function_audit_2026-12-01/finmind-browser/complete/browser_acceptance.json)

## 其他修復與仍待查驗的資料

| 來源 | 處理結果 |
| --- | --- |
| 登錄日線、特徵、分鐘線排程 | 改為逐欄讀取 dotenv。合法空白、引號或字面上的 Shell 語法都不會觸發命令。修後的原分鐘排程在 21:23 完成一輪。日排程把三家交易所的相同分鐘追新交給原分鐘執行者，Bybit 特徵排程也不再重抓相同 K 棒。 |
| 本機容量與寫入競爭 | 供應商呼叫前先確認資料卷。檢查拒絕或既有寫入鎖忙碌會留下延期收據，串行與平行執行都會將真正的錯誤傳回。Bybit 資金費率保留上一份完整結果，當次共享容量錯誤不會再覆寫成數百個商品各別失敗。 |
| TWSE／TPEx 違約交割 | 官方維護頁與真正的無資料回應有不同處理。保留維護頁雜湊與原游標，等候短暫退避後重查。TWSE 恢復後已讀回 1,976 列，至 11 月 30 日，TPEx 違約交割及定期定額抽樣分別有 4,510、1,761 列。 |
| 期交所 | 正式商品主檔能區分舊神達 FUF 對應 2315，以及 PSF、PS1、PS2 對應 3706。調整型契約仍需各期乘數公告才能納入依固定乘數計算的研究。部位歷史、OpenAPI 與 VIX 階段已由原服務跑完。本次期貨投組全量產製曾因容量保留門檻延期。[商品核對](../artifacts/data_quality/downloader_function_audit_2026-12-01/taifex-contract-readback.json) · [期交所調整型契約](https://www.taifex.com.tw/cht/4/sSFAdjustedInfo) |
| 元大／MOPS／TEJ | 元大 140,219 個登記公布日已核對。MOPS 7,216／7,260 份納入分母的季報通過持股驗證，14 份原件仍需辨識或更正。00667 已核對 17 頁、197 筆，00658L 另有官方半年報 10 項。TEJ 指定日期清冊已驗收的 28／28 日保留原驗收時刻；行情批次另行累計。 |
| FinLab | 21:54 的一般表工作清單有 179 項必要工作待處理，當時沒有必要工作被標成阻塞。21:57 的批次記錄顯示正在取得資料。月營收樣本的 262 列已依收據驗證。FinLab 使用自己的流量、分鐘與逐筆排程，會員及額度與 FinMind 分開計算。 |

22:04 的面板仍有 211 筆在範圍內的受阻登錄，其中 55 筆有來源品質待核、28 筆缺歷史發布證據。其餘列逐項附帶原原因與執行者。內政部核對中的原始日期及金額保留在原收據，缺少歷史首發證據的總體指標保留其推定時刻。每一種經濟數值的缺口都需要相應來源證據才能結案。

22:31 循現行增量讀取器查驗 Bybit 資金費率舊收據中的全部 404 個商品。當時已有 2,045,785 列，觀測時間聯集為 2020-03-25 16:00 至 2026-11-29 08:00 UTC。22:47 原寫入鎖釋放後的更新完成，404／404 商品成功、失敗 0 個，共 2,050,319 列，較讀回時多 4,534 列。分鐘線全歷史是獨立工作，上輪有 162 個商品在本機容量或掛載確認時中斷。新版會在本機共用檢查延期時停止派送，保留成功項與游標，由原排程續查。[逐商品讀回](../artifacts/data_quality/downloader_function_audit_2026-12-01/bybit-funding-retained.csv) · [資金費率回補收據](../artifacts/data_quality/downloader_function_audit_2026-12-01/bybit-funding-recovery.json)

NOAA 目錄先前回傳 HTTP 500。22:50 原排程只用一個新請求就恢復本批 7／7 個已實作來源，NOAA 的 11 筆目錄已逐檔核對大小與 SHA-256。其他來源沿用有效收據。往後會保留伺服器錯誤和下次重試時間，獨立來源可繼續執行。[公開資料目錄收據](../artifacts/data_quality/downloader_function_audit_2026-12-01/keyed-provider-recovery.json)

23:05 Bybit 原分鐘追新排程完成 932／932 個商品。Binance 與 OKX 在同輪留下延期狀態。尾端追新與較早的全歷史缺口各自保留收據，前者成功只能證明該輪檢查的範圍。

23:34 的全來源快照仍列有 168 筆受阻登錄，其中 55 筆是來源品質待核，28 筆缺乏歷史發布證據。Dune 的查詢曾回傳 HTTP 403。OpenBB L1 原作業在上一輪觸及 40 分鐘逾時，23:26 已由正式服務重試。這批尚有延期或未驗證的項目，因此全來源驗收的退出碼為 2。[全來源驗收摘要](../artifacts/data_quality/downloader_function_audit_2026-12-01/runs/20261201T152237358543Z-2253560/summary.json)

另行驗證了兩項較晚的修復。Coin Metrics 在本機容量或掛載取樣阻斷時停止排入新批次，保留同批已完成的商品和同時完成的其他批次。Bitwise 改用分開的基金、歷史曲線及持股區塊後，解析器須先確認有唯一基金與曲線。用既有官方原檔重建出 2024-01-10 至 2026-11-30 的 1,446 筆淨值與市價觀測、11 月 30 日的 BTC 持股。本次原檔沒有可驗證的結構化儲備快照。這次重播查驗了原檔與解析結果，正式增量由原發行商下載器接續。[Bitwise 原檔讀回](../artifacts/data_quality/downloader_function_audit_2026-12-01/bitwise-retained-readback.json) · [並行派工回歸](../artifacts/data_quality/downloader_function_audit_2026-12-01/coinmetrics-dispatch-verified.xml) · [發行商回歸](../artifacts/data_quality/downloader_function_audit_2026-12-01/crypto-etf-verified.xml)

## 重跑

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/check_downloader_functions.py --run-tests
```

每次執行寫入獨立目錄，完成後才更新 `artifacts/data_quality/downloader_functions/latest.json`。省略 `--run-tests` 可以只取當下狀態，當次沒有執行的測試會標示未量測。加上 `--extended` 可擴大至直接匯入下載套件或登錄來源下載程式的測試模組。

若驗收中途更換了實際執行的程式或測試檔，檢查器會保存該輪紀錄與變動路徑，再重跑一次。只有輸入穩定的一輪會計入測試結果。

在持續開發的 WSL 主機，可用下列指令驗證固定版本。指令在私人掛載命名空間中唯讀掛載本次程式碼，正式下載器沿用原本掛載與佇列。報告保存受測檔案的 SHA-256、測試結果與當時的實體讀回。

```bash
bash scripts/run_isolated_downloader_audit.sh --run-tests
```

退出碼 0 表示本輪檢查通過，1 表示檢查失敗，2 表示有延期、外部阻塞或證據不足。當次的 JUnit 報告、各提供者狀態、函式清單和樣本收據可用來重現判定。庫存中的首尾日期也應配合個別資料集的缺日、空回或退市證據解讀。
