# 下載器功能與正式資料驗收

## 2026-12-07 凌晨的冷庫與追新

00:46 核對 4,459 個登錄項目、164 個來源標籤。原先列出的 76 項中仍有 20 項需要擷取或核對。55 項內政部資料保有可驗的官方原檔，原檔異常另列品質待辦。FinMind 美股歷史分鐘還有 55 個分區。本輪原服務回報工作卷容量不足，分區的來源失敗、權限拒絕及重試耗盡均為零。面板已能區分額度、磁碟等候及來源錯誤。[逐項差異](../artifacts/data_quality/downloader_function_audit_2026-12-06/original-76-comparison.json)

Binance 於 00:09 取得原發布工作，已核對 2,648,649 檔的清冊，開始驗證 283.14 GB 的大型檔案。Bybit 已核對 4,246,679 檔，進入 93.95 GB 小檔的封裝與寫入。安裝每個封包期間，面板仍顯示該階段累計的位元組數。新版本要等完整清冊提交及獨立讀回。先前已核對的固定版本分別為 11 月 14 日與 11 月 15 日。[目前階段與估時](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-fred-public-current.json) · [既有版本收據](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-predecessor-readback.json)

E 線上擴容後，Bybit 與 OKX 的原分鐘服務分別完成 930 與 559 個標的。Binance 單輪完成 377 個後再次觸及容量登記競用，之後的原排程會從先前尚未派工的標的起跑，仍檢查整份名單。收據分別記錄當時所有寫入者的總需求和下次單筆重試需要的位元組數。00:58 的新收據顯示 E 距 96 GiB 保留線差 98.81 MiB，當輪在呼叫 API 前暫緩。原始服務的最新整輪收據、部分進度及 BTC 固定分段的收盤價與時間可各自讀回。[分鐘資料讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-minute-after-expansion.json) · [擴容驗收](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-capacity-final-readback.json)

用三家交易所的真實 BTC 分鐘資料，各重播 8 次新增 5 列，比對 4 種分段大小及每輪整表讀回。1,024 列分段的後續新增配置量合計 1,495,040 bytes，8,192 列為 22,708,224 bytes，減少 93.4%。小分段增加讀回次數，樣本的單輪時間依交易所而異。新的一分鐘尾端檔使用 1,024 列分段，既有分段仍按原版本讀取。[逐交易所量測](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-minute-grain-replay.json)

00:13 發布的 OpenBB FRED 長表有 114,505,962 列，這一批新增 61,218 列、來自 8,192 個原檔。從正式 DuckDB 依來源分段重讀，逐列的日期、序列、浮點值、空值、擷取時刻及原查詢均與原檔一致。四批累計獨立驗收 169,721 列、21,238 個原檔。該次正式收據仍有 54,409 個已下載原檔、508,868 列待發布。[第四批比對](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-fourth-wave-query-readback.json)

00:10 原下載器在寫 SQLite 完成紀錄時遇到寫入鎖，00:27 原監督服務啟動下一輪。修正後完成的整批結果先取得寫入權，再更新請求次數與狀態。暫時鎖定時在記憶體保留同一批結果。優先排程器連上既有清冊，新增任務每 256 項釋放寫入鎖。面板保留同批任務的多次取樣，以跨越輪次的平均速度估計，另列短期實速與每秒兩次的理論最早時間。[公開面板](https://penguin72487.ddnsgeek.com/data-monitor/) · [瀏覽器讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-fred-public-browser.json)

下一個 FRED 日期批次在接受前會核對每個已成功原檔所屬的已發布分段、正式查詢的列數與觀測日期範圍，以及全部有效分段的版本雜湊。原排程在 `_state/fred_completed_waves/` 留存各批的目錄、來源空回及查詢驗收收據。00:57 已用正式 DuckDB 實測快照核對，當時還有取得中的請求。[當前查詢快照驗收](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-pinned-current-query-proof.json) · [兩家交易所固定版本再核對](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-midnight-fixed-heads.json)

01:02 公網讀回時，Binance 大檔已處理 39.56／283.14 GB，Bybit 小檔已處理 18.15／93.95 GB，階段估時分別為 04:37 與 03:48。FRED 本批的 318,048 個請求中已有 79,830 個取得資料、466 個回覆空資料，剩 237,752 個。按同批跨輪次實速估計 12 月 8 日 18:38 完成本批請求，兩次／秒的理論最早時刻為 10:03。當時 Bybit 分鐘服務的可用空間距門檻差 14.32 MiB，原排程在送出請求前暫緩。[分階段進度與估時](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-fred-public-current.json)

## 2026-12-06 晚間進度與收據

Bybit 清點了 4,246,679 檔、183,863,504,802 位元組，讀回 62 個既有封包的 2,031,616 筆檔案索引，持續核對原始位元組。Binance 上一輪完成 2,633,758 檔的清點，正等待原冷庫寫入者交接。兩個既有固定版本已核對提交收據、清冊 SHA-256 與物件記載大小。新版的完成時間須包含封裝、末次來源檢查與提交。發布鎖、E 工作卷容量及 D 冷庫容量各自保留等待原因。原分鐘收據記錄 Binance 578 檔及 Bybit 930 檔完成更新。[固定版本讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-predecessor-readback.json) · [公網各階段進度](https://penguin72487.ddnsgeek.com/data-monitor/)

Binance 13 檔與 OKX 2 檔先前因工作卷容量寫入失敗。本輪透過原分鐘下載器針對同一批代號補抓，讀回指定時段內的 132,272 筆不重複分鐘資料，並核對標記價與指數價的有效筆數。146 個特徵擷取步驟皆有成功收據。原下載器可在後續增量週期重試容量延期的標的。[逐檔讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-feature-capacity-repair-readback.json)

OpenBB FRED 的 329 個目錄共 642 頁已有成功收據。22:56 的觀測請求共 318,048 個，其中 67,158 個取得 660,634 列、460 個回覆空值、250,430 個待處理。23:12 發布的正式 DuckDB 包含 114,380,217 列。兩次增量各從 758 與 4,096 個原始檔逐列比對正式查詢結果，共 43,976 列，日期、來源查詢、抓取時間、浮點值與空值均相符。第二批將每組 32 個相容序列寫成同一分段，4,096 個原檔共建立 128 個分段。該次發布收據另記錄 64,107 個已下載原檔、619,566 列待壓實。面板依原始請求、已下載原檔的查詢進度、本輪壓實及已發布長表分別更新。[首批比對](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-evening-wave-query-readback.json) · [第二批比對](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-grouped-wave-query-readback.json)

原有 76 項必要擷取告警中，55 項內政部資料已核對 60 個官方 ZIP 的 SHA-256、成員 CRC 及 28,877,481 筆原始列。其日期與欄位異常另列為資料品質問題。22:37 完成的清冊仍有 21 項必要擷取或驗證工作。不同時間新增及解除的告警可按來源識別碼在歷次收據間比對。[內政部原始檔核對](../artifacts/data_quality/downloader_function_audit_2026-12-06/moi-source-quality-readback.json) · [逐項稽核](../artifacts/data_quality/downloader_function_audit_2026-12-06/current-repair/latest.json)

23:30 的完整面板稽核有 20 項必要擷取或驗證告警。TEJ 完整明細查詢逾時曾使這個數字降為 12。面板現在可以單獨核對原生清冊與歷史任務索引，保留待辦及最後核對時間。再次直接查詢原佇列和清冊，確認 9 張表仍待複核。[TEJ 待複核清冊](../artifacts/data_quality/downloader_function_audit_2026-12-06/tej-review-native-confirmed.json)

23:37 FRED 再發布 256 個分段。從正式 DuckDB 讀出的 64,527 列，逐列與 8,192 個原檔相符。三輪累計驗收 108,503 列、13,046 個原檔。這一版長表共有 114,444,744 列，同一份發布收據記載另有 58,819 檔、561,117 列待發布。面板依兩次正式發布間的實際吞吐估計這批原檔所需時間，另外列出尚未下載的請求。[第三輪比對](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-third-wave-query-readback.json) · [公網瀏覽器驗收](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-fred-public-browser.json)

23:55 已依授權將 E 線上增加 1.5 GiB。首次 Windows 到 WSL 的連線逾時，當時原生 VHD 已擴容，ext4 尚待處理。原維護程式從同一目標續跑，Windows、區塊裝置及 ext4 最終均為 4,004,831,559,680 bytes，工作卷 96 GiB 的發布門檻和 ext4 的 4 GiB 保留區皆通過核對。三家交易所的分鐘寫入原先按整張尾端資料表加 64 MiB 估算空間。現在整表估計超過餘裕時，依變動分段的實際寫入分配空間，保留工作卷和實體磁碟檢查。若連實際寫入也無法容納，下一輪會先檢查最近短缺的位元組數，再呼叫來源。[擴容讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/cex-capacity-final-readback.json)

## 2026-12-06 分鐘線、冷庫與 FRED 增量

Binance 冷庫發布原先持有原生分鐘與日線寫入鎖，鎖內包含全目錄清冊與封裝。讓原持鎖工作在安全寫入點退出後，分鐘下載器已在原排程完成 578 檔更新。冷庫改為短暫固定控制檔和不可變分段，再放行下載。前一版清冊讀回發現 12 個原生寫入暫存檔，新版只排除符合原產生器名稱的未提交暫存檔，舊快照保留原樣。新冷庫版本仍需清冊、內容及發布收據驗收。

Bybit 訓練刷新實測以 108.262 秒完成本機寫入階段，在原鎖上完成交接後，冷庫可單獨處理 4,148,049 個檔案、約 176.9 GB 的來源。已觀察到同時間原始分鐘下載正常取鎖，冷庫保有自己的發布鎖。第一次冷庫續跑清點完成後遇到 E 工作卷容量保留門檻。短暫的相互搶占改為等待原寫入者釋放容量，容量延期與來源爭用有各自收據。後續依清冊、路由、封裝及驗證的實測速度估計，保留已封存物件供續跑。[Bybit 刷新收據](../artifacts/data_quality/crypto_training_latest/refresh_receipt.json)

OpenBB FRED 原固定計畫止於 2026-07-18。增量工作沿用原下載器，利用 FRED 既有發布目錄的更新時鐘，從每個序列在已驗證長表的最後觀測日之後取資料。第一頁的 329 個目錄均已取得，本機從留存檔復原 102,443 列目錄記錄與 52,666 筆子工作引用，復原階段未再送出來源請求。13:20 從正式 DuckDB 讀回 DGS10、CPIAUCSL 和 UNRATE 合計 104 列，並核對請求範圍、日期唯一性、列數與來源檔 SHA-256。正式 L1 版本為 114,336,241 列、103,226 個來源分段，最新觀測到 12 月 3 日。13:32 已完成 1,503 個有資料的觀測請求，待處理或執行中的請求有 162,158 個。按目前每秒兩次估計，當下已知請求最早於 12 月 7 日中午完成，後續分頁、重試及 L1 驗收另計。[目錄復原證據](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-catalog-local-recovery.json) · [L1 獨立讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/fred-incremental-l1-readback.json) · [FRED 發布序列官方文件](https://fred.stlouisfed.org/docs/api/fred/release_series.html)

13:05 重跑清點時，前次 77 項中的央行外匯存底發布和主計總處發布版本已退出必要阻塞清單。13:19 新一輪清點列出 76 個必要項目，包含重新列入的財政部發布索引。該列和財政部原稿列共用三個仍缺原稿的月份。讀回涵蓋 4,455 個登錄項目與 164 個供應商標籤。[本輪清冊與驗收](../artifacts/data_quality/downloader_function_audit_2026-12-06/current-repair/latest.json)

13:35 公網面板讀回 FRED 增量佇列，已有 1,891 個請求取得資料或查明空值，171,443 個待處理，另有 10 頁目錄待展開。以當時每秒兩次的配置估計，已知佇列最快約 12 月 7 日 13:24 完成。Bybit 第二次清點完成時為 4,153,600 個檔案、177.2 GB。冷庫發布在後續路由及封裝產生實測速率後才能估整批完成時間。[公網資料面板](https://penguin72487.ddnsgeek.com/data-monitor/)

## 2026-12-06 重開機復原

11:48 的故障發生於 E 工作卷對外正式掛載前。當沖模型的私有唯讀 bind 在 C 盤建立了 13 層空目錄，E 掛載保護拒絕遮蔽它們。原目錄完整保留在 `/srv/.stockagent-workspace-c-bind-skeleton-20261206`。12:03:42 原掛載服務復原，12:06 原交接服務驗收全部 27 個資料別名。當沖程序維持原 PID，並在其私有掛載環境重讀相同的 checkpoint 與設定雜湊。[本輪現場檢查](../artifacts/data_quality/downloader_function_audit_2026-12-06/deployed-status/latest.json)

正式開機設定已讓使用 E 模型路徑的服務等待掛載成功，並在掛載恢復時喚回原服務。六個受影響的下載與日線投影服務加入既有資料交接順序。實體工作卷先核對原登錄 UUID 和標記，通過後才允許掛進正式路徑。既有五分鐘開機稽核增加 E 掛載及資料別名的讀回。[開機讀回](</var/lib/stockagent/boot-recovery/latest.json>)

觀測器恢復期間，面板會保留已驗證清冊、保留該批次的觀測時鐘，並顯示重驗狀態。ETF 歷史接到實際的每分鐘回補計時器，已排程解析、等寫入鎖及缺官方原件分別顯示。Bybit 訓練刷新改在原共享鎖等待一個分鐘週期，取得鎖後才開始其執行時間預算。

12:18 公網摘要讀回 4,454 個登錄項目與 164 個供應商標籤。SEC 與 ETF 發行商的正式批次取得 48 個成功收據，SEC 主體映射缺口為 0。內政部本機收據記錄 60 包、28,877,481 列，原始檔中的 243 列欄位異常與 537 列可疑日期已標記，後者包含 326 列無法採用的日期。交易日保留來源欄位，發布時間按公布證據另記。[公開面板](https://penguin72487.ddnsgeek.com/data-monitor/) · [內政部來源規格](https://plvr.land.moi.gov.tw/DownloadOpenData)

本輪隔離回歸通過 3,104 項測試，後續變更再通過 352 項聚焦測試。公網 Chromium 實測顯示 4,454 項及「待重驗」。12:28:56 原登錄日常追新完成。Binance 分鐘來源的鎖由既有冷庫發布持有，稽核以裝置與 inode 核對持有服務，供下一輪區分寫入競用及來源故障。FRED 現有長表可查詢，下一輪 L1 壓併已排入原服務並等候來源觀測器完成重驗。TEJ 選擇權行情的最新時間以有資料的實際批次收據為準。[隔離測試](../artifacts/data_quality/downloader_function_audit_2026-12-06/isolated-acceptance/latest.json) · [公網讀回](../artifacts/data_quality/downloader_function_audit_2026-12-06/public-browser-readback.json)

截至 12:35，OKX 562 個標的及 Bybit 953 個標的的 UTC 日線已核對至 12 月 5 日的投影時窗。Bybit 本機因果訓練日表讀回 413 檔、446,289 列，包含保留歷史檔。冷庫發布耗盡租約，D 的公開索引仍指向 11 月 15 日的批次。原始下載器繼續使用其原有排程及配額。[Bybit 資料驗收](../artifacts/data_quality/crypto_training_latest/bybit/summary.json) · [Bybit 發布收據](../artifacts/data_quality/crypto_training_latest/refresh_receipt.json)

2026-12-05 的基準清冊記錄 4,454 個登錄項目、45 個憑證宣告、34 個資料根目錄與 64 個限流政策。登錄項目也包含來源說明、衍生檢視與備援關係。要估計下載工作量，使用 `work_class=required_acquisition` 及個別工作清單，再根據發布時間與資料收據判定是否到期。[端點、憑證與排程清冊](../artifacts/data_quality/downloader_function_audit_2026-12-05/baseline_sources/summary.json)

## 驗收方法

| 檢查項目 | 可核對的證據 |
| --- | --- |
| 功能與入口 | Python 定義、命令列參數、Shell 語法，以及測試期間實際執行過的函式 |
| 憑證與排程 | 憑證宣告、既有收集服務、實際啟動時刻、計時器下一次觸發，以及本次 systemd 生命週期的依賴失敗 |
| 下載與恢復 | 行情時鐘、共享配額、分頁、逾時與重試、工作租約、斷點接續、暫時不可執行及來源權限 |
| 寫入與發布 | 已提交收據、指定檔案或增量成員的 SHA-256、Parquet 列數及資料抽讀 |
| 對外讀取 | 面板快照生成時間、狀態與進度一致性，以及公開讀取路徑 |

完整清冊及阻塞明細，由每次稽核目錄的 `endpoints.csv`、`functions.csv`、`owners.csv`、`capabilities.csv`、`readbacks.csv` 和 `blocked.csv` 共同提供。測試結果可由 `tested-source.json` 與 `junit.xml` 核對當次版本。實體讀回取樣的範圍記於 `readbacks.csv`。[驗收摘要與檔案路徑](../artifacts/data_quality/downloader_function_audit_2026-12-05/current-acceptance/latest.json)

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/check_downloader_functions.py
bash scripts/run_isolated_downloader_audit.sh --run-tests
```

退出碼 `0` 表示本次範圍通過。`1` 表示找到實際失敗。`2` 表示仍有受阻、延期或未驗證項目。預設快速檢查讀取現有本機資料、面板快照與服務狀態。隔離測試使用暫存來源與受控回應。

## 這次修正的故障路徑

- 永豐啟動器用受限的 dotenv 讀取器載入行情憑證。原先共用 `.env` 中合法的其他來源設定被 Bash 當成指令，會讓下載器在登入前退出。美股的拒絕與暫緩收據現在保留下一次計時器檢查時間。
- 來源索引等待原服務資料布局與已登錄資料掛載先嘗試完成。OpenBB L1 每輪在進入正式壓併前確認索引程序與 UNIX socket 已就緒。掛載身分變化仍走原索引的重新核對程序。
- 依賴失敗以本次 systemd 的原始 job 記錄為證，計時器帶入的舊時間戳以未驗證顯示。等待中的 job 會保留先前退出結果，並顯示當前正在等待。
- FinMind 的 TXO 日行情視窗遇到部分 HTTP 回應中斷時，可保留已驗收區間，並沿原流程拆開中斷的區間。已耗盡重試的舊工作可根據原計畫及舊收據恢復到待執行。
- Bybit 資金費率收據從實際已封存的增量檔案取 SHA-256，單檔失敗也能寫出其餘標的的收據。原訓練日頻服務遇到原始行情寫入或本輪確有新產出的租約到期，會在釋出鎖後按 30 秒重試。增量投影沿用已驗收前綴的分鐘網格資訊，從前一日分鐘資料重算後綴及跨界交易遮罩。[實體資料同值驗證](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-incremental-policy-parity.json)
- Binance、OKX、Bybit 的 UTC 日線投影在磁碟准入暫緩時保留上一輪收據，停止派發新標的並顯示已處理數。原服務會在兩分鐘後重試該暫緩碼。
- Frankfurter 修正增量起日附帶上一筆匯率引發的整批驗證失敗。來源公告日期沒有前進時重用完整歷史收據，沿用每季重核。 [Frankfurter 官方方法](https://frankfurter.dev/methodology/)
- TEJ 以原始請求、橋接程式雜湊和桌面否定結果認定實際執行時間。佇列延後記錄結束時間時，仍須驗證桌面結果落在原有時間窗內，並確認該段只有一份原始查詢計畫。[桌面原始證據](../artifacts/data_quality/downloader_function_audit_2026-12-05/tej-native-clock-verified.json)
- Dune 直接 SQL 提交被拒絕時，首筆有明確的 `401` 或 `403` 就記入既有帳戶門檻。接續輪次保留狀態並等待重新檢查。這次補了整輪測試，覆蓋帳戶門檻寫入及下載鎖關閉。
- FinLab 將每分鐘配額取樣及本機工作量估算交給兩個獨立服務。本機估算沿用收據、已通過的實體檔驗證與原下載順序，並以本機 UNIX socket 查詢排程。首頁依當前模式使用分鐘或逐筆標題。
- 資料面板沿用已驗證的 Parquet footer。每輪在既有檢查者逐檔處理，讀取累計達到 8 秒時把其餘工作留給下一輪。日期清冊批次確認新成員的身分，當輪額度耗盡後沿用同一來源版本的待查證清冊。仍持續接收新增和刪除事件。面板保留已驗證版本的時鐘，稽核會把它與目前服務快照的時鐘分開檢查。
- 永豐分鐘資料追到目標日期後，若仍有來源缺口，面板保留來源品質待核對狀態。HFT 衍生表缺查驗收據時顯示待稽核。
- TEJ 詳情和目錄讀取同時受阻時，面板從上一份已驗收的六欄目錄保留表名、頻率和來源歸屬。當輪進度、列數和估時保持未知。已核對實際公開清冊的 255 個 TEJ 識別碼。[面板目錄讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/monitor-production-registry-readback.json)

## 實體資料證據

OpenBB FRED 的長表可由現行 DuckDB 檢視查詢。清單列出 473 個資料成員和 114,336,137 列，日期涵蓋 2000-01-01 至 2026-07-18。本次另外核對一個成員的 SHA-256、Parquet 列數與 DuckDB 讀值。[FRED 長表讀回證據](../artifacts/data_quality/downloader_function_audit_2026-12-05/openbb-fred-long-readback.json)

來源索引於 23:51 完成重新登錄並恢復 UNIX socket。其後來源寫入期間，索引的即時一致性檢查仍回報暫緩。OpenBB L1 已重新執行，收據為 `archive_busy`，等待歷史寫入者釋出工作區。[來源索引讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/source-observer-restored.json) · [L1 原收據](../data_openBB/_state/l1_compaction_attempt_latest.json)

Bybit 資金費率在台北時間 22:51 啟動的原服務輪次取得 405 檔、2,058,774 筆，失敗 0 檔。12 月 6 日 00:10 完成 405 檔 00:05 UTC 因果日表，437,178 列、失敗 0 檔，耗時 66.585 秒。後續驗收報表讀回 445,884 列，包含 8 檔保留歷史。訓練入口使用同一封存來源，並獨立核對歷史公開特徵 445,752 列與轉存前的 128 欄值完全一致。[資金費率](../data_bybit/funding/funding_summary.json) · [405 檔實體讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-all-symbols-native-readback.json) · [實際報表](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-report-native/summary.json) · [增量轉存值等價證據](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-pit-migration-content-equality.json)

三家交易所已補跑 2,093 檔 UTC 日線投影。Binance、OKX、Bybit 分別有 578、560、930 個標的覆蓋到 12 月 4 日，完整 1,440 分鐘格分別為 578、557、929 個標的。各自以 BTC 分鐘來源重算，寫入值及列數一致。[三所日線讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/cex-daily-20261204-readback.json)

Frankfurter 官方匯率五機構驗收通過。共用目錄一個請求，四家有新資料的機構各一個請求。德國央行已存區段維持 1948-06-21 至 1998-12-30，其他機構依實際公告更新。[五份回讀與日期](../artifacts/data_quality/downloader_function_audit_2026-12-05/frankfurter-official-readback.json)

Coin Metrics 於 23:50 完成本輪 3,560 個資產、32 個指標和 3,267,475 列。另核對目錄、報表與摘要雜湊，並讀回 BTC 的 6,546 列。[原收據和讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/coinmetrics-current-readback.json)

TEJ 原服務核對桌面並恢復執行後，23:48 完成一筆下市選擇權下載。已重讀 91 列，核對原始與正規化檔案雜湊。[恢復後首筆讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/tej-recovered-live-readback.json)

OSOL 清算後從現役代號索引消失。下載器現在以 SEC 文件確認的歷史 CIK 回補並比對原始申報，已驗收 2021-08-24 至 2026-09-02 的八筆申報索引及一份適用的主要申報文件。[OSOL 讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/sec-osol-native-readback.json) · [SEC 最後一份申報索引](https://www.sec.gov/Archives/edgar/data/1868282/000149315226041230/0001493152-26-041230-index.htm)

Bitwise BITB 的發行商改以網頁文字發布儲備。已用 12 月 5 日 23:36 封存的原始 HTML 重算 12 月 4 日資料，儲備 34,348 BTC、信託淨資產 34,347 BTC。來源日期以日為單位，精確時間欄維持空值，資料可用時間沿用實際取得時鐘。這次回補額外請求 0 次，實體表讀回 50 列歷史觀測。[BITB 實體讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/bitwise-public-disclosure-readback.json) · [Bitwise 官方公開頁](https://www.bitwiseetfs.com/single-asset/bitb)

FinMind Complement 已用原執行者完成 TXO 歷史。2001-12-01 至 2026-12-02 共 5,073,474 列，其中原四段 3,375,454 列，新兩段 1,698,020 列。已獨立核對六個成員及最後合成檔的 SHA-256 與列數，佇列已有正式完成收據。[區段讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/finmind-txo-window-readback.json) · [合成檔讀回](../artifacts/data_quality/downloader_function_audit_2026-12-05/finmind-txo-final-readback.json)

12 月 6 日 00:30 的 FinMind 檢查讀到官方帳戶上限每小時 20,000 次、本系統滾動 60 分鐘計數 19,660 次。這份收據包含保留配額、實際請求量和觀測時間。[FinMind 排程與流量收據](../data_finmind/dispatch_status.json)

期交所公開行情原服務已補跑，22:54 正常退出。135 個 OpenAPI 登錄端點中，127 個取得本次收據，8 個由既有管線負責，失敗 0 個。公開來源另有歷史文件解析與 OCR 缺口。[期交所本次目錄收據](../data_taifex_public_history/openapi_latest.json)

FinLab 原本每分鐘的合併服務在 55 秒逾時，估算停在 12 月 3 日。拆開後，正式用量取樣連續多次在約 1–2 秒存檔。首輪本機重驗約 140 秒，同晚暖態測得 8.95、11.32、13.31 與 20.48 秒。公網已讀回新估時，持續追新時以畫面上的量測時間為準。[FinLab 面板](https://penguin72487.ddnsgeek.com/finlab/)

Dune 帳戶在當晚一次實際查詢仍回 `403`。現有 67 個到期分區已標記為權限暫緩，下一輪沿用該狀態。[原下載器收據](../data_dune_crypto/download_summary.json) · [Dune 官方方案與 API 說明](https://dune.com/apis-and-connectors)

永豐美股正式行情登入於 12 月 6 日 00:05 仍回 `BadRequestError`，下一次排程檢查為台北時間 01:05。台股原服務與排程已可讀回。[美股原排程收據](../artifacts/data_repair/shioaji_us_history/scheduler.json) · [永豐正式環境金鑰說明](https://sinotrade.github.io/zh/tutor/prepare/token/)

隔離回歸涵蓋 76 個模組，3,051 項通過，實際呼叫 2,573 個已登錄的函式。17 組功能、24 項 Shell 檢查和 19 個實體讀回樣本通過。面板後續修復另有 250 項聚焦測試通過。公網瀏覽器實走 192 案例，覆蓋桌面、兩種手機尺寸、164 個來源頁及無 IntersectionObserver 的相容模式。[隔離回歸](../artifacts/data_quality/downloader_function_audit_2026-12-05/final-acceptance/latest.json) · [面板後續回歸](../artifacts/data_quality/downloader_function_audit_2026-12-05/monitor-registry-and-footer-final.xml) · [公網瀏覽器驗收](../artifacts/data_quality/downloader_function_audit_2026-12-05/panel-repaired/acceptance.json)

正式快照曾用 481.323 秒，其中日期清冊耗時 374.600 秒。修正後的三次可核對輪次分別為 41.946、60.091 和 68.078 秒，日期讀回各輪維持來源驗收。各輪需核對的變更不同。[計時紀錄](../artifacts/data_quality/downloader_function_audit_2026-12-05/monitor-production-registry-readback.json)

## 尚待驗收

台北時間 12 月 6 日 00:41 的面板快照有 4,454 個登錄項目，68 個必要項目需處理或補證據。55 個為內政部資料的原始交易日期或隔離列需核對，另有歷史發布證據、期交所舊公告、ETF 明細、Yahoo 日頻和 Dune 權限。期交所規則的 4,316 份解析缺口中有 4,187 份待 OCR，另有 44 份舊檔來源不可用。原生服務的權限、租約和寫入等待保留在 `owners.csv`。[現場檢查摘要](../artifacts/data_quality/downloader_function_audit_2026-12-05/deployed-status/latest.json) · [逐項待處理明細](../artifacts/data_quality/downloader_function_audit_2026-12-05/deployed-status/runs/20261205T164216852805Z-2167950/blocked.csv) · [期交所規則收據](../data_taifex_public_history/rules/manifest.json)

Bybit 發布前保存已驗收的本機資料身分與雜湊。發布逾時後，原服務可以使用同組資料重新取得一次租約。原始下載器更新輸入時，續跑先重驗並重算變動部分。12 月 6 日 00:44 的冷庫發布仍在全目錄盤點階段耗盡執行時窗，D 仍指向 11 月 15 日的版本。原始行情和本機日表各有更新後的收據。[正式資料的增量證據](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-resume-native-witnesses.json) · [發布續跑回歸](../artifacts/data_quality/downloader_function_audit_2026-12-05/bybit-publication-resume.xml) · [原發布收據](../artifacts/data_quality/crypto_training_latest/refresh_receipt.json)

Yahoo 本輪美股已寫入 12 月 4 日行情。最後四個查無資料的舊代號為 INM、CWAN、OAKUR、WSR。INM 於 11 月 9 日改為 MTRI，已讀回 MTRI 至 12 月 4 日。CWAN 已被收購，OAKUR 已暫停及下市，WSR 已完成合併，目前留存檔止於 6 月 26 日。個別舊代號的歷史歸屬、退場日前覆蓋與原始檔來源仍須核對。[Nasdaq INM 更換代號](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2026-803) · [SEC 存檔的 CWAN 公告](https://www.sec.gov/Archives/edgar/data/1866368/000119312526282050/d21570dex991.htm) · [Nasdaq OAKUR 暫停](https://www.nasdaqtrader.com/Trader.aspx?from=05%2F21%2F2024&id=nasdaq-security-status-updates&page=234) · [NYSE WSR 終止上市通知](https://www.sec.gov/Archives/edgar/data/876661/000087666126000617/ruleprovisionnotice.htm)
