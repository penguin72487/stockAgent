# 2026-11-15 下載器、儲存與恢復紀錄

本輪優先恢復 FinLab、FinMind、TEJ 的原執行者，並清點其餘來源。以下區分「程式有執行」、「來源已回覆」、「檔案驗證通過」與「全歷史完成」。目前三者已有實際來源回應與檔案回讀；尚不能宣告全來源歷史完整，或所有工作檔都已成為原生列級增量。

## 清冊與範圍

全來源清冊更新時間為 **2026-11-15 23:34 台北**，執行環境／限流清冊為 23:39；FinMind 工作量細表保留 23:06 的快照，後續操作及回讀證據另有自己的時間。

|清冊|數量與用途|
|---|---|
|[資料、API、日期與排程](../artifacts/data_quality/acquisition_restoration_2026-11-15/source_bundle/README.md)|2,762 筆監控登錄列；包含彙總與別名，不是互斥資料集數|
|[API 設定清單](../artifacts/data_quality/acquisition_restoration_2026-11-15/source_bundle/api_inventory.csv)|45 個憑證來源；28 已設定、16 未設定、1 部分設定。只有欄位名稱及存在狀態，沒有金鑰值；存在不等於授權驗證|
|[資料根目錄](../artifacts/data_quality/acquisition_restoration_2026-11-15/runtime/data_roots.csv)|33 個維護中的 `data_*` 根；逐一記錄實際路徑、裝置、唯讀狀態與宣告格式|
|[程式入口候選](../artifacts/data_quality/acquisition_restoration_2026-11-15/runtime/collector_program_candidates.csv)|164 個登錄或 Git 可見的下載／更新候選程式；共用函式、包裝器與工具不是獨立帳號執行者|
|[服務與 timer](../artifacts/data_quality/acquisition_restoration_2026-11-15/runtime/service_units.csv)|267 個 StockAgent service/timer，包含非下載服務；template 不冒充已執行的 instance|
|[限流規則](../artifacts/data_quality/acquisition_restoration_2026-11-15/runtime/rate_limit_buckets.csv)|64 個共用／OpenBB policy；逐項保留數量、秒數、依據與官方文件。宣告規則不代表啟用狀態，也不能跨重複 bucket 相加|
|[FinMind 每資料集明細](../artifacts/data_quality/acquisition_restoration_2026-11-15/finmind/inventory.csv)|110 個唯一資料集：Sponsor 58、Complement 47、Free 4、未接 binary owner 1|

上述清冊使用現有監控登錄、收據、設定、檔案 metadata 與 systemd。沒有掃描所有 Parquet，也沒有為了清點重抓 provider。來源首末日、筆數、發布時間、預期更新時間、實際 timer 與完成證據分欄保留；空白表示未知。

## 儲存現況

33 個根皆可讀寫，其中 23 個位於 E 工作卷對應的 ext4 裝置、10 個位於本機主要 ext4 裝置。這是本輪掛載觀測，不能把每個根所見的相同可用容量加總。Windows 實體餘裕另由原容量守門測量，仍保留 64 GiB 一般下載驗證餘裕。

|層次|實際方式與限制|
|---|---|
|執行中的下載工作區|原 provider 根與 SQLite 佇列持續寫入；FinLab／FinMind／TEJ 使用原本登錄的 E bind，不建立第二份帳號 owner|
|FinMind 已接上的原生增量來源|保留舊 baseline，新結果寫入 `working_incremental_v1` 的不可變 Parquet、內容雜湊及小型收據；有些 dataset 使用整日 object。不能推論全部來源都已使用相同布局|
|FinLab|一般資料仍包含 SDK 寬表與版本物件；分鐘／tick 以商品、交易日、內容雜湊物件及收據保存。來源修訂與 SDK 快取有各自語意|
|TEJ|每個精確查詢有 request、attempt、原始結果、Parquet 與 SHA 收據；查詢分片與全表增量是不同概念|
|其他公開來源與加密貨幣|仍混合原始 CSV／ZIP、分區、hot tail、Parquet 與正規化 current view；部分 view 更新仍會重寫|
|版本湖與冷庫|沿用 D immutable lake／packed manifest 與內容重用；完整邏輯版本可以引用舊物件，不需要複製全量。這不等於所有 producer 都已改為列級 append|
|NAS|本輪沒有取得新的 NAS 完整驗收證據，也沒有操作 NAS 刪除或宣告冷備份完整|

本輪沒有刪除原始資料、舊 baseline、失敗證據或冷備份。

## 排程與配額

流量不是共同的 `10 req/s`：帳號小時請求、每日 MB、每日列數、IP 權重與介面序列化必須各自限制。彼此獨立的來源繼續並行；同帳號多個 queue 共用同一額度。資料已發布且追新到期／有限優先查詢先執行，再處理缺口、低優先 tick 與可用餘額的交叉校驗。

|來源|已核對的上界／分工|本輪現況|
|---|---|---|
|FinMind|帳號回報 Sponsor Pro **20,000 次／小時**；原共用 limiter、16 個下載 worker、2 個落盤 worker。整日 object 與 JSON 端點按已實作的資料形狀分工|持續下載美股分鐘歷史，已從 2025-03-20 推進到 2025-03-19。近期一批 367 次、76.29 秒、零失敗；這是批次速度，不能當成整個滾動小時已用額度|
|FinLab|帳號回報 **5,000 MB／日**，每分鐘取樣；08:00 台北重置。一般資料追新、有限優先請求、分鐘線、剩餘配額 tick|一般資料 1,709 個 key 中 1,708 有收據；仍有 1 個來源空表。期貨優先查詢改為近期先查，同一輪曾連續 **86／86 成功**，之後正常交回一般資料追新|
|TEJ API|官方帳號 **500 次／日、50,000 列／日、10,000 列／頁**；API 與 Wizard 維持既有精確事實分工|今日列數已用滿 50,000，不能因呼叫數還有餘額繼續取列；原 timer 下一個來源日邊界檢查為 11/16 00:00:05 台北|
|TEJ Smart Wizard|沿用單一桌面 owner、資料幾何切片與最短開始間隔 2 秒；這個本機間隔不是 TEJ 官方限額|已恢復連續執行，保留原本有界回放與來源錯誤隔離。沒有盲目多開 Excel 搶同一查詢狀態|

FinMind 官方方案見[方案說明](https://finmind.github.io/Pricing/)。FinLab 官方說明每次盤中查詢最多 31 個日曆日，期貨先補可下載的近期官方資料、歷史覆蓋仍在累積；尚未上架不能當成零成交，也不能把請求下界當成真正起日。[盤後逐筆與分鐘資料](https://studio.finlab.finance/docs/details/intraday)

FinMind 在 23:06 的清冊有 **18,583,145 次已知候選工作**，不是缺少 18,583,145 筆行情。當時全域模型（包括等待期間新增追新）估計最快 12/27、中位 12/29、較慢 2027/01/03；估計會隨回應速度、額度、來源可得性及新工作變動。`TaiwanStockFinancialReportFile` 尚缺 binary owner，沒有被算成已完成或虛構為零工作。

## 本輪實作與回讀

1. **TEJ 啟動恢復**：只針對下載專用活頁簿辨認外部連結提示，選擇 Disable；沒有啟用外部連結或降低巨集安全設定。恢復已安裝的 vendor menu、驗證桌面與原身分，原監督程式接手。
2. **TEJ 舊逾時工作**：初始化進度在啟動 Windows 前由 Python 寫入，不能視為原查詢已送出。只有精確原請求、完成為 UNKNOWN 的 attempt、較新的已驗證 Windows boot、目前 idle 介面與既有使用者回放授權均符合，才續抓；保留原 UNKNOWN、舊診斷及 SHA，不改寫成未送出。23:16 已獨立核對 12 份新來源收據，其中 3 份非空、共 384 列；其他為明確來源空回覆。[回讀](../artifacts/data_quality/acquisition_restoration_2026-11-15/tej-source-readback.json)
3. **FinLab 排序**：近期交易日優先，但顯式指定的 request 優先序仍保留，沒有刪除舊日期待辦。原服務自然載入新程式；已驗證 TJF／UDF／UNF 三個期貨日分區共 67 列與實體 SHA、Parquet 列數。[回讀](../artifacts/data_quality/acquisition_restoration_2026-11-15/finlab-source-readback.json)
4. **FinMind**：沿用健康的原下載執行者；實際驗證 AAPL／MSFT／NVDA 三個分區共 1,173 列，檔案雜湊、大小、股票代碼與日期皆符合收據。過程中 E native probe 曾暫時失敗，原容量守門阻止新請求後自行恢復；沒有繞過容量檢查或重新登入。[回讀](../artifacts/data_quality/acquisition_restoration_2026-11-15/finmind-source-readback.json)
5. **DGBAS**：兩篇舊 redirect failure 重新確認已可取得，使用原 collector、原來源鎖與 limiter 補齊；**654／654 篇、零失敗**，獨立核對 Parquet SHA 與 654 列。[回讀](../artifacts/data_quality/acquisition_restoration_2026-11-15/dgbas-readback.json)
6. **Binance**：官方 exchangeInfo 回報 PREDICTUSDT 為 PREMARKET，指數／基差端點實測回 `-4144 Invalid pair`。只對當次官方 PREMARKET 身分標記這兩項 `not_available_premarket`，保持 null，其他八項照抓，正式上市後自動恢復。精確單商品實跑 15.61 秒、11 次呼叫、30,648 列；沒有覆寫全市場進度。[官方公告](https://www.binance.com/en/support/announcement/detail/5ef55cf8358e4a48b2512a156e89c8e5)
7. **OpenBB**：取消正常啟動前的全目錄暫存檔整理，改為明確 `--quarantine-stale-temporaries` 才執行；來源與正式 shard 驗證保留。將「是否有工作」的全表 COUNT 改為索引存在查詢，將 `plan_token !=` 的全歷史掃描改為兩個索引範圍查詢。現場存在查詢 0.013 秒，這只是單一查詢量測，不能宣稱整條管線已到硬體極限。全目錄掃描修正已由重啟採用，後補的 COUNT／範圍查詢修正會在下一個 owner 啟動採用，沒有中斷已開始的 HTTP 工作。另將 9 筆舊 OECD 404 增量查詢接到既有新版 adapter，建立新 task identity 並保留舊錯誤；九筆已收到 `NoRecordsFound`，只算該請求範圍的來源空回覆，不能當成新增經濟觀測或全歷史完成。[回讀](../artifacts/data_quality/acquisition_restoration_2026-11-15/openbb-repair-readback.json)
8. **期交所**：補上 systemd 的既有 WSL 身分初始化，容量守門已實際通過，取得最新契約目錄與 **41,449 筆官方期貨結算資料（2014-01-02～2026-11-13）**。選擇權建表使用原期貨寫入鎖的共享模式；recent tick 與結算下載在建表失敗時仍繼續。修改執行中 shell 曾造成一次 EOF 中斷，後續重跑已通過該階段；後續操作不再改動正在執行的 shell。

## 仍未完成的範圍

- FinLab `management_change_events:變更交易開始日` 來源空值；更早分鐘／tick 歷史沒有完整發布分母，仍保留探索與重查。
- FinMind 財報／年報原檔 `TaiwanStockFinancialReportFile` 尚未接 binary 下載；其他資料集亦不能因已檢查空值而宣告全歷史完整。
- TEJ 仍有個別來源驗證／metadata 工作隔離，與大量尚待下載的歷史；恢復監督執行不等於清完佇列。
- OpenBB 的 EIA 三個舊價格工作簿仍有來源格式／路徑問題，25 個 repair 工作及權限類 provider outcome 需分別處理；沒有全域清空失敗狀態。
- OpenBB 的全量最終驗收與部分 metadata 彙總仍有成本；本輪只量測及修正上述已定位的啟動掃描，未宣稱所有運算只剩硬體下限。
- 期貨原始抓取已恢復，但既有 v4 訓練投影需要至少 1,937 個 slot、契約只有 1,936；選擇權全鏈建表另外遇到 2004-01-27 的到期日證據要求。這兩項是下游資料／模型契約問題，沒有擅改既有 checkpoint 或捏造到期證據。新增原件收據狀態，讓已取得的原件可獨立核對。
- 來源工作區仍混合格式；本輪未聲稱完成全來源純增量遷移、NAS 驗收或空間回收。

測試證據放在 [本輪目錄](../artifacts/data_quality/acquisition_restoration_2026-11-15/)。包含 TEJ 236 項恢復／來源語意測試與原生 Windows 30 項策略檢查、FinLab 優先派工 110 項、Binance 47 項、清冊 10 項，以及 OpenBB／TAIFEX 各自的針對性回歸。測試計數有重疊，不能直接相加當作獨立案例總數。
