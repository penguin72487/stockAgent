# 當沖面板無人值守：反覆事故、恢復責任與驗收

最新分層驗收：[2026-12-02 公網功能清冊、逐項實測和未解阻塞](tw_day_trade_dashboard_acceptance_2026-12-02.md)。

2026-11-30 修訂。八個都是正式策略；目前只運作模擬帳戶／紙上執行。這份清冊處理已留有證據的故障類別，不是交易可成交、外部服務永不掉線或實盤切換許可。

## 為什麼會一直修同樣的事

最典型的是 08:30。把八模式上架後留存的 11/19～11/30 原定公網瀏覽器收據，依官方交易日逐日對齊，排除事後測試：**八個交易日的盤前顯示都是 0/8**。11/19、20、23、24 有看見當日來源驗收，仍沒有當日策略參考；11/25、26、27、30 在原窗口沒有可驗證的來源通過。這兩種失敗不能都叫「下載太慢」。11/19 證實暖機後最終來源版本又變了，11/20、23 有來源寫鎖等待的證據。不能據此斷言每一天都因 GPU 忙碌。對應的八次開盤有五次最終可見八模式、其中四次逾原顯示期限；11/24、25、30 分別只見 7、6、4。七個已結束的收盤窗口五次 8/8、一次 4/8、一次 0/8。在頁面看到八份不是券商成交，也不代表一秒內完成。

[逐日、逐模式原收據與 SHA](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/phase-history.json) · [獨立重算](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/verify_history.py) · [原生來源／暖機讀回](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/native-preopen-producer-source-evidence.json)

## 故障清冊：哪些能自動恢復，哪些必須保留阻擋

| 故障症狀與歷史例證 | 責任與驗收，不靠人工每天重做 |
| --- | --- |
| [重開機、公網連不上](all_services_boot_recovery_2026-10-05.md)：Windows、WSL、服務、DNS／TLS 斷在不同層 | Windows 保持原開機啟動路徑。既有守護程式平日每分鐘、週末每五分鐘、啟動後 90 秒巡檢；本機狀態與真正公網 HTTPS 分列。只修明確停止的必要服務／排程，不因某一 API 失敗重啟運轉中的行情或執行器。這次未中斷主機實測冷開機，也未單獨驗證每種 ISP 或雙棧。 |
| [排程時鐘、watchdog 重啟](tw_day_trade_watchdog_performance_2026-11-13.md)：心跳、低速 I/O 與外部調時混在一起 | 使用獨立主機時鐘與新鮮的原生心跳；單一時間檢查逾時現在產生「時鐘未證實」而不丟掉整輪其他檢查。未來的引擎／Discord 心跳不算新鮮。保留原批次提交與持久證據，不以背景假心跳救監督器。 |
| [來源清冊、除權息、資格和版本](tw_opening_preview_recovery_2026-11-30.md)：下載完成不等於可用 | 08:30 來源驗收、開盤前最終檢查與守護程式共用來源契約，核對核准的每一項名稱、真正觀察／套用版本、時間與有證據的例外；筆數相同不能取代。07:25 起由原 owner 重驗，守護補啟同一個服務並有冷卻，不自行下載、覆蓋或假造來源。 |
| [MIS、永豐、FinMind取價](tw_opening_service_review_2026-11-02.md)：5xx、逾時、沒首筆或帳號無權限 | 原有多源並行／重送和精確當日交易清冊。區分「有首筆」「證實無首筆」「尚未取得」，保留用昨收的來源、時間及模型用途；未知不是零成交，參考價不是買賣盤。來源 5xx、停市或不授權無法靠重啟永久消失。 |
| [盤前模型、GPU、Discord](tw_day_trade_daily_signal_phases_2026-11-18.md)：資料已好仍 0/8 | 正式 08:30 工作者在時點前就位；等 GPU 不持來源讀鎖，取得後重新驗來源、模型和時間，按模式保存未開始／等待／重建／發布原因。08:45 期貨參考仍只在閒置時執行，09:00 原生發布另行驗收。盤後工作、Gateway、模型暖機分列；Gateway 活著不能把 V8 維護失敗改成成功。 |
| 開盤原始測速每天相同壞列：10/30～11/30 共 22 份首秒收據 | 單一跨日壞列曾被重複計入。原 08:55 清冊驗收現在一併鎖定兩份日誌的身分、SHA 和完整行邊界；以後只解析有證據的當日區間。換檔、截斷、新壞列或有歧義仍拒絕。當天的舊驗收不重寫，沒有盤前證明也不推測日期。[相同位元組與當日輸出比對](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/attempt-suffix-final.json) |
| [舊倉卡住、張／股誤認、缺流動性、盤後未平](tw_day_trade_0901_volume_unit_repair_2026-09-22.md) | 同一策略分開列「算出目標、已發布、模擬委託、已確認成交」；只有可歸屬的永豐模擬成交回報才算券商回報。守護現在從盤前就能指出上個交易日尚未對帳的部位，不能代為平倉。保留原逐版訊號、TP/SL、沖銷、股數／費用／損益、晚報去重、帳本世代和可回復點。11/30 原生券商優先試辦日設定仍是 11/23，不開啟實盤或自動延展試辦。 |
| [分鐘曲線、期間報酬、估值與基準](tw_day_trade_recovery_2026-11-04.md)：有線不等於各模式均完整 | 每次公網抽查針對精確交易日，按策略核對從 09:01 開始應有的不同分鐘，允許正在發布的分鐘；收盤後要求 270 個。基準、其他策略或持倉估值延用不能補成該策略的缺點。這是顯示涵蓋，不是逐分鐘來源價驗收；原盤後分鐘修復 owner 仍以原下載器及帳務證據處理。 |
| [冷讀、503、頁面重刷和選取範圍混淆](tw_opening_preview_recovery_2026-11-30.md)：首頁 200 不代表明細可用 | 除原生同頁瀏覽器驗收外，守護實際從外部網址讀最新訊號、當日歷史、最近事件並查回應內容。正常五分鐘抽查，失敗下一輪重讀；同一取樣不重算成新成果，上一版回應分列。公網傳輸不占帳本維護鎖。最近事件是有限視窗，完整修訂冷讀不是一秒 SLO。 |
| [公網資產快取、IPv6、首屏、裝置與日期篩選](WEB_PROJECT_REVIEW_2026-09-12.md)：在一台電腦可用不代表不同裝置／網路都可用 | 保留有內容版號的共用 JS、同頁更新及作用範圍檢核。守護狀態不再硬寫「156來源」或把逾期成功顯示成綠燈。本輪是 penguin 透過公網網址的 Chromium 實測，不是從不同 ISP、斷電重開或全尺寸驗收。 |
| [報酬基準、每日與累積績效](tw_futures_benchmark_path_repair_2026-10-05.md)：切日期、換倉與帳戶規模改變分母 | 策略淨值、所選開始日的相對報酬、已／未實現損益、三條買入持有基準分開；不得靠重設絕對資金、補畫行情、或把保證金補足當交易獲利來通過圖表驗收。本輪未重算歷史帳本或重新認證全部基準數值。 |
| [儲存成長、備份、程式換版與鎖](penguin_wsl_storage_layout_review_2026-11-20.md)：舊資料重掃／寫不下令重啟更慢 | 由原資料 owner 使用封存的收盤歷史、當日追加和同世代增量索引；正式資料不因低空間自動刪除。鎖、已驗證複本、實體 Windows 空間和 guest 空間分開；部署只採用驗過的來源差異，單次修復不能發佈其他工作樹變更。 |

## 日常操作不依賴聊天視窗

- 網站的「最新」是已驗收的後端與靜態檔版本，不是工作樹的最後寫入時間。程式由當前正式版往前切，
  前端檔案隨正式版封存；公網 HTML 從實際資產產生版本網址，舊網址不會把新內容快取一年。
  [本地 Git 發布紀錄與換版流程](agents/git.md#daily-git-maintenance)只記軟體；
  行情依原下載器發布版本，持倉依交易引擎已確認的帳本提交，互不取代。
- 「最新模擬持倉」有三個不同日期：面板交易日、原始持倉交易日、行情／估值的觀測日。
  舊倉未沖銷時保留原成交，不靠更新時間把它算成今天的成交；盤後參考訊號也不能替代開盤執行。
  收盤估值只採同日已驗證的持倉曲線或完整的 270 點現金曲線；缺權益證據時顯示待核。
  股票參考價跟隨原下載器選定的資料版本。官方明示零成交與未取得來源分列，均不填價格。
  三條市場基準使用所選交易日的估值分片，保留現股與大台各自的行情時間。
  [回歸測試](../test/test_tw_dashboard_session_valuations.py)核對日期與來源隔離；
  [訪客瀏覽器驗收](../scripts/verify_tw_dashboard_session_cards.py)核對三個區塊，`--watch-auto` 另外驗證同頁自動更新。
- 即時診斷在 `artifacts/operations/tw_day_trade_guardian/latest.json`。先看 `components.scheduled_public_phases`、`prior_session_inventory`、`source_events.verification_errors`、`public_dashboard.external_readback`。若有單一公網錯誤先看哪一條路徑；`sampled_this_tick=false` 會保留原取樣時間。`minute_grid` 的缺點不會把可讀的路徑說成斷線；`ready` 也不代表每個回報都有成交。
- 只有原時段、同交易日、正確模式清冊且不重新導覽的公開瀏覽器證據能通過顯示驗收。人工樣本、舊資料、尚在等待、缺席和晚到分開，保留過去期限錯失；盤前、開盤、收盤 timer 與開盤稽核 timer 納入既有自動重新啟用流程。
- 原生守護 timer 可用 `bash scripts/install_tw_day_trade_simulation_service.sh --guardian-only` 獨立安裝；不會重啟交易或 Discord。下一交易日 12/01：07:25 來源、08:29 啟動真實瀏覽器、08:30 盤前、08:55 原始日誌邊界、08:59 開盤觀察、09:00 開盤。排程啟用、模擬測試和事後回放都不是當日實績。
- 尚須實際驗證：下個盤前的八模式同頁發布、實際開盤延遲；11/27 未對帳的四模式與 V8 盤後維護另有其阻擋。不得因後續服務恢復覆銷原始失敗。新故障優先加到既有 owner 的重現測試並驗證真正交付，不盲目延長 timeout、增加重啟或放寬成交規則。

## 部署後的實際結果與限制

- 12:06:48，新版 Discord 的正式回讀通過：只切 Discord，包括交易引擎在內的六個受保護單元身分未變、原生 Gateway 與引擎帳本版本已確認；這次操作 0 筆券商委託、0 次正式帳本改寫。八模式原生暖機獨立通過。[受控部署](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/discord-native-adoption.json) · [實際服務、暖機、同頁與排程驗收](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/native-acceptance.json)
- 12:06～12:08 整頁真實瀏覽器只導覽一次，最後看到八張策略卡、最新完整修訂的首頁 100／14,393 筆和 150 筆最近事件，曲線在原頁繼續更新。**整段並非零錯誤：訊號明細、歷史曲線各有一次 HTTP 503。** 當時 gateway 亦記錄來源日誌投影換版重試；未能把每個 HTTP 錯誤唯一對應到一個後端事件。後續 HTTP 200 和同頁恢復不能覆蓋原錯誤；這是交付能恢復，不是證明零中斷。[逐項 HTTP 與瀏覽器讀回](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/public-browser-final.json)
- 當天仍有 1 億、多基底、多基底 22、V8 合計 456 筆前期未對帳部位；依要求不動正式帳本。V8 盤後正式歷史的失敗與盤中維護讓路仍是兩件不同的事。使用未變更的測試基線另有 [4 個既有缺少測試設定檔](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/source-legacy-after.xml)，[修前亦失敗](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/source-legacy-before.xml)；並未宣稱全庫通過。

### 這次公網交付

| 類別 | 仍觀測到異常／範圍 | 判讀 |
| --- | ---: | --- |
| API 可用性 | 2／3 條 | 一次換版觀測中訊號與曲線各有一次 503；最近事件未見 503。 |
| 執行狀態呈現 | 0／1 個畫面 | 八個模式同列，不混淆四個已發布與四個已算出目標的策略。 |
| 同頁更新 | 0／1 個分頁 | 這次實際恢復不需重刷；沒有據此宣稱每種裝置、網路不會斷。 |

### 資料與自動化正確性

| 類別 | 仍觀測到異常／範圍 | 判讀 |
| --- | ---: | --- |
| 來源清冊與新故障注入控制 | 0／1 份清冊；0／2 類控制 | 來源驗證及日誌邊界回歸通過；未重寫過去結果。 |
| 分鐘資料 | 4／8 個模式 | 本日截點的分鐘點不足。其他四個的顯示涵蓋不等於所有價量已被獨立核實。 |
| 服務與帳本版本同步 | 0／1 對 | 這次原生引擎及 Discord 回讀吻合，不推論券商成交。 |
| 歷史損益數值、逐圖來源 | 不適用 | 本輪沒有重算財務帳，不能算驗過。 |
| 下次盤前八個策略 | 尚未觀測 | 12/01 欠八份真實盤前顯示；尚無結果不算零失敗。 |

範圍互有重疊，不合加成整體正常率。[逐項驗證依據](../artifacts/operations/tw-unattended-recurrence-20261130.bnTivQ6K/review-coverage.json)

## 11/30 後續：換版讀回、V8 維護與 11/27 舊倉

- **讀取換版**：訊號與分鐘曲線只保留通過完整提交檢查的回應。前一版的存續上限為 65 秒；必須配對引擎、模式清冊、交易日、公開價格政策、查詢範圍與回應格式。訊號另外驗證各模式的交易日。保留不是最新、不能延長存續時間，也不能讓不同分頁或篩選混用。HTTP 回應明示 `X-StockAgent-Paper-View: retained`，不得被瀏覽器或代理快取；同頁保持已驗證的內容並重新讀取新提交。未受控的 IO 錯誤或沒有可核實前版仍發出原有警告，不合成空資料或正常狀態。
- **實測**：隔離環境在兩個具名讀取點注入日誌投影競態，兩個 API 各 3 次 `200 retained`；同頁保留訊號和曲線，隨後追上新版本。正式 gateway 於 12:51 切換；[公網單一頁籤](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/public-cutover-browser.json)讀到訊號 6 次、曲線 4 次 HTTP 200，採樣畫面未清空，沒有重刷。單次觀測只這個範圍，其他背景請求的取消仍如實保留，並非任一用戶、冷請求、長期故障或未來任一切換的零停機保證。[隔離驗收](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/isolated-cutover-browser.json) · [原生部署](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/public-adoption.json)
- **V8**：11/29 23:31 子程序在摸到分鐘執行快取前遇到 `ENODEV`；同一秒是 E 工作快取的掛載依賴失敗。工作集讀取服務另有「D 固定映像裝置世代變更」的原始錯誤。11/30 既有讀取服務已重新驗證工作集；[獨立的正式版本檢查](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/discord-release.json)可從同一個掛載開啟目錄、新版已驗凍結的 trainer。新版只對既有列管的年度分鐘工作集提早檢查；遇到特定掛載錯誤就請原掛載單元恢復、把具名等待狀態還給原盤後重試排程。不能把不存在、其他來源損壞或實體容量問題當成快取已就緒，不寫入其他未驗證的磁碟。12:53 [只切 Discord 的原生驗收](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/discord-adoption.json)，引擎未重啟，正式帳本不改；現有 13:40 排程會重試，完整歷史結果仍需原生工作回讀。
- **456 筆舊部位**：四個模式均為 11/27 13:25 已進入撮合流程、未取得通過的終局收盤證據而保留；實際普通轉倉數為零。11/27 14:31 [下載回報](../artifacts/data_refresh/tw_public/events/download_runs/20261127T143153511169/download_report.csv)顯示兩份 OHLCV 都是 `ok`，實際抓的是 11/26，不能證明 11/27 收盤。引擎到 23:59 仍查詢，跨日後正式收盤路徑只受理新日期，11/27 不再自動覆核。兩份相同 SHA 的 11/27 原始收盤檔有 11/28 00:16 的固定證據，這不是宣稱交易所的首次發布時間。現有守護循環按原交易日核對資料與價格格點，觀察到 456/456 筆官方收盤價，其中 1 億 440、Multi-Basis 9、多基底22 1、V8 6。狀態為「價格證據已齊、對帳未套用」。未接受或推定永豐成交、未變更數量／費用／損益，也未更動正式帳本。盤前優先窗口停做此較重的復核。

另外用[公網瀏覽器切換日期查詢](../artifacts/operations/tw-cutover-reconciliation-20261130.BCz9uXyZ/cross-session-browser.json)，11/27 訊號、11/30 完整訊號修訂與跨日分鐘歷史皆為 HTTP 200、新鮮回應。兩個訊號查詢仍分別花約 13.72 和 14.82 秒，不應把沒有 503 解讀為冷查已高速。

12/01 台北時間：08:29、08:58:30、08:59 的既有公網瀏覽器排程仍以原時點逐策略觀測。08:30 搶先看和 09:00 正式開盤訊號分開判定；受舊倉阻擋者報告阻擋原因，試算不抵正式提交。此文件不將排程或隔離測試當作 12/01 的成功收據。

### 11/30 盤後：訊號明細冷讀與正式歷史讀回

較早公網兩種查詢曾花 13.72、14.82 秒。用同一個公網 Chromium 設定與查詢參數重跑，修正前首讀為 9.44、9.54 秒，其中伺服器各占 9.18、9.31 秒；下載、JSON 解析及瀏覽器無法解釋這段差距。隔離讀取固定同一份已提交的訊號日誌：邏輯長度 232.29 GB，與較早索引之間有 2.22 GB、587,241 行新增。舊索引追補仍先打開完整提交鏈，逐行拆解、查日期；查全修訂還需把當日新增行轉為欄式再落盤。新版從已驗證父提交定位、整批讀取完整行，並讓一次讀取與欄式轉換重疊。仍驗來源世代、舊前綴與末行完整性，移轉或改寫時走原核對路徑。

| 同條件首讀 | 修前 | 修後 |
| --- | ---: | ---: |
| 公網，11/27 最新版本 | 9.44 秒 | 4.12 秒 |
| 公網，11/30 全修訂 | 9.54 秒 | 7.14 秒 |
| 固定來源與同一個較早磁碟索引（含 profiler），11/27 最新 | 26.77 秒 | 13.92 秒 |
| 固定來源與同一個較早磁碟索引（含 profiler），11/30 全修訂 | 53.00 秒 | 36.92 秒 |

兩份隔離查詢的完整公開回應雜湊、筆數和分頁相同，沒有縮短歷史或加掃描上限。關閉 profiler 後，最新版本隔離追補 11.61→9.27 秒；全修訂在正反兩種執行順序下分別為 37.17→41.15 與 43.75→44.29 秒，不能宣稱全修訂的極冷追補加速。下一個瓶頸是新增封存段的驗證、欄式轉換及暫存與最終 Parquet 的兩次編碼；不應在請求上重做前綴的投影。公網跨日曲線兩輪各有 1,626 點（1.39→2.56 秒），暖讀的單次樣本亦變慢；未將這兩項說成加速。隔離量的是一次追補逾 2 GB，不與已存在部分索引的公網結果混比。工作樹 604 項、精確待部署封裝 27 項回歸通過。16:11 只切換公網閘道，原生執行器及 Discord 皆未更換；同一頁籤讀回訊號與曲線，無重新導覽、無 503，其他背景請求的取消仍留在收據。

[公網修前](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/public-baseline.json) · [公網修後](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/public-after.json) · [原生切換](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/public-adoption.json) · [同頁瀏覽器](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/public-cutover-browser.json)

- **V8**：13:40:24 原工作者回報 `completed_session_not_ready`，不是正式歷史完成。11/30 上市／上櫃收盤、參考檔與清冊已到；除權息權益與公開衍生特徵仍停在 11/27。獨立依 Discord 原生封裝讀正式歷史路徑：`fold_complete` 的範圍僅到 11/12，正式日報酬表未找到，不能用其他資料夾的檔案宣稱 11/30 完成。交易所把維護頁回為 HTTP 200，MOPS 的 HTML 在一行中間截斷，舊快取反覆交付壞資料。新增入庫檢查，保留失敗原件與節流；[原下載器已重抓完整 MOPS 檔](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/mops-native-retry.json)，可解析 975 筆事件。重抓曾被寫過的失敗收據阻擋；歷史回收改為依「路徑＋雜湊」分辨版本，只能跳過雜湊、大小吻合且能獨立確認失敗類型的原件。一般收據不符仍拒絕。[實際新舊收據隔離回讀](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/retained-official-response-recovery.json)、105 項來源回歸及 52 份已驗收來源相容性均通過。這些證明不取代正式衍生來源驗收及 V8 實際完整重建。
- **456 筆**：獨立 [唯讀對帳候選](../artifacts/operations/tw-signal-cold-and-prior-audit-20261130.NnPIxzXc/prior-close-reconciliation-candidate.json) 按 11/27 可追溯的官方收盤價試算，四模式為 440／9／1／6 筆。用精確算術及正式記帳函式的隔離輸出互查價格、股數與費用，回讀的正式帳本部位指紋相同。此候選不可套用；無新增正式成交、損益、曲線或券商委託，四模式的原執行護欄仍保留。

### 11/30 傍晚：搶先看延遲的收盤依賴

截至 17:15，公網的當日目標日期是 11/30，8 個模式均未發布當日收盤參考。可見的 2,228 筆仍為 11/27 參考。上市／上櫃 11/30 收盤及官方參考已到；完整除權息權益與公開特徵仍停在 11/27。17:06 的原下載器收據記錄 33 個 MOPS TLS 握手失敗、7 個 ETF 查詢逾時；其工作排了 3,414 個歷年配股清單和 4,599 個明細。既有 Discord 觀測器正常，但持鎖或沒有新來源收據時不會把前版重標成當日，V8 歷史亦不等於搶先看。

- **減少可避免的失敗面。** 歷史收據仍驗整份 SHA，先按來源檔路徑與必要年分挑選，再解析 JSON。固定同一組 140 份、374 MB 的清冊，兩版挑到相同 251 份收據，查找 20.16→2.38 秒，不包含後續 HTML 解析。ETF 日更只對已離開兩個可修訂年度的資料重用最後正式驗收、原始請求與檔案 SHA 都相符的版本；取樣 22/26 個，與前一正式交易日的 22 份解析完值一致。2025、2026 仍須讀取所需的當日來源；較早年度如需主動補查，沿用原 `repair`，不標成日更新下載。重用既有每執行緒 HTTPS 連線，TLS／網路失敗會丟棄失效連線，仍照共享限速且不關閉憑證驗證。
- **缺件由原工作者恢復。** 原下載器已花完單請求重試且寫出當日的缺件收據時，收盤驗收不再連持同一把鎖重跑整批，明確交回既有來源排程退避。錯誤日期、舊檔或未留下收據的崩潰不會套用這項分流。下一個原生驗收進程才會採用這段程式；沒有終止仍在進行的舊處理。仍須有新的完整來源收據、模型發布及公網讀回才能確認恢復。
- **同一頁用一致的日期算完成度。** 收盤參考詳情將目標日已更新的模式、筆數，與保留的舊參考分列，不再用當日標題加上上一日的「8/8」。公開資產更新後以真 Chromium 一次導覽驗證新 SHA，後續約一分鐘的輪詢未重刷或出現 503，當時資料仍是 0/8。測試另覆蓋同頁由零、部分到全部當日模式，以及零目標的區分；沒有更動帳本、委託或執行器。

[來源回讀與同條件測速](../artifacts/operations/tw-preview-freshness-20261130.363kkx3c/source-receipt-bench.json) · [公網實測](../artifacts/operations/tw-preview-freshness-20261130.363kkx3c/public-preview-browser.json)

### 11/30 傍晚續查：原下載器剩餘缺件

16:26 開始的舊收盤工作持鎖約 79 分鐘，單筆重試完後仍重跑整個權益階段四次。17:45 的新收據將 40 個失敗收斂到 2 個：MOPS 股利總表 26/26、配股清單 3,414/3,414、公告明細 4,612/4,612；僅剩證交所 ETF 2025、2026 年兩份清單，各在讀取回應時達到 20 秒單次逾時。另測交易所的機構投資人查詢及月份範圍較小的 JSON 報表，仍逾時，未驗證等價或接入。不以 HTTP 200 維護頁、盤前觀測或舊年快取冒充本次所需的當日來源。

- **只重算變動資料。** 股利總表解析快取改驗實際載入的解析函式、所依賴的規則、套件版本及原文雜湊；不明依賴仍以整個模組驗證。410 份已驗證的衍生快取由原封存內容移轉。實際兩輪從首份總表完成到開始配股清單，分別為 6 分 49 秒和 6 秒；這是當日相鄰兩次實跑，包含歷史回讀，並非隔離的純 CPU 對照。兩輪均解析出 18,999 筆總表事件。
- **先修真正缺的請求。** 當日同一官方參考及標的清冊世代的失敗項移到原工作清單前面；來源世代不一致即重新確認。前一年度的個別 MOPS 明細在連線失敗時，只允許重用當日清單仍列出、編號／日期／標題完全相符、原文可由過去已驗證收據重讀的公告。保留原觀測日期，不沿用舊清單，不在拒絕存取或來源內容不符時降級。本輪 MOPS 最終由原來源取回，未使用此備援；另以歷史收據及故障測試驗證備援。
- **正式工作換版驗證。** 17:52 的收盤驗收實際只跑權益階段一次，保留兩個缺件、標記 `official_entitlements_incomplete`，完成後釋放鎖，由原來源事件工作接手。此輪清單和明細仍全部通過；4,612 份明細約花 14.8 秒，ETF 最後兩份重試的尾端約 162 秒。兩份官方 ETF 清單完成後才驗收 11/30 權益、重建公開特徵，最後查八模式的公開訊號日期與發布時間。17:46 公網 API 保留 11/27 參考；同一公網頁面觀測至 17:52:37，只有一次網頁導覽、沒有觀測到 503，也沒有觀測到任何 11/30 新訊號（0/8）。不能把程式測試、下載進度或舊資料顯示當成發布成功。沒有更動正式交易帳本或委託。

[快取移轉收據](../artifacts/operations/tw-source-recovery-20261130.sxnMLve7/parser-cache-installed.json) · [舊公告獨立讀回](../artifacts/operations/tw-source-recovery-20261130.sxnMLve7/historical-disclosure-witness.json) · [172 項回歸](../artifacts/operations/tw-source-recovery-20261130.sxnMLve7/qualified-regressions.xml) · [正式釋鎖收據](../artifacts/operations/tw-source-recovery-20261130.sxnMLve7/native-deferred-finalizer-1752.json) · [公網觀察](../artifacts/operations/tw-source-recovery-20261130.sxnMLve7/late-close-public-observer.json)

### 11/30：當沖資料責任清單與下載器備援

公網讀回八個模式：1 億、Multi-Basis、多基底22、Factorized、Unit MGDA（1,000 萬及 200 萬）、Projection L1、V8。這八個模式共用市場資料，不各自發出八份請求。模型輸入、行情、成交證據、公開展示按用途分流。

| 用途與必要資料 | 原責任來源 | 可接的備援與界線 |
| --- | --- | --- |
| 交易日曆、上市／上櫃交易清冊、停／復牌、當沖資格、價限及企業行動 | TWSE、TPEx 的當日清冊／公告；配股、換股等由對應的 MOPS、交易所及發行人原件驗證 | 同一官方來源的備援入口、原下載器收據、來源有效日期與標的相符的官方個別公告；券商／FinMind／TEJ 可核對，不用舊清冊或零量推定有無資格。 |
| 盤後和 08:30 使用的已完結日未還原 OHLCV、除權息、行情衍生與當時已發布特徵 | `finalize_tw_public_completed_session.py` 驗兩交易所收盤、原工作者 `stocks`、除權息權益和 `tw_public_stock_daily`；個別模型固定原設定、欄位次序及 checkpoint | 櫃買／證交所另一官方入口；FinLab、FinMind、TEJ 已驗證同義的事件、單位及時間可核對。不同頻率、調整價或缺少原始時鐘的快照，不可填作正式模型當時的特徵。 |
| Factorized 額外輸入 | 綁定原 `factorized_manifest` 和 SHA 驗證過的字典：14,720 通道，分屬 MOPS 14,130、FinLab 350（350 張表）、FinMind 185、官方 TW public 31、台灣總經 13、FRED 11；既有 `run_finlab_daytrade_priority.py` 管 FinLab 依賴 | 原表及收據先用；缺件精確登記 `provider_priority_query_v1`，等原 owner。供應商欄位不能未驗證就替換 checkpoint 所用資料。通道數也不等於每日應重抓的數量。 |
| 08:45 期貨參考、09:00 現股首筆及盤中價量／買賣盤 | 若模式啟用 08:45，用正確個股期貨合約的首筆；現股 `opening_price_acquisition` 的共用 Shioaji、官方 MIS | FinMind 快照與有權限的 Fugle 走同一取價 owner；TAIFEX 官方資料可補相符的歷史證據。已知無首筆與未知缺價分開，昨收只作模型參考，不能變成成交價格或容量。 |
| 分鐘曲線、重播、價格和容量證明 | 當日觀測及原分鐘收集器，優先本機已驗證 Shioaji 原始分鐘／逐筆 | FinLab 精確股票×交易日分區；FinMind 用原 Sponsor／Complement 經註冊的有效分區，核對市場與張／股。缺分鐘非零量；後來補到的 bar 不冒充即時逐筆或券商成交。 |
| 訊號、模擬成交、持倉、費用、權益；0050／2330／台指期基準；對外顯示 | 同版訊號與正式帳本，永豐模擬成交回報和明標的紙上模擬分開；基準讀股價和 TAIFEX 合約來源 | 僅原來源能重建已記錄的交易事實。曲線、網頁/Discord 的讀回應各驗實際版本。FinLab／券商受限原文不發布到公網；模型可用和可公開是兩個門檻。 |

**本次實作。** 上市 ETF 的當年與前一年報表採證交所正常入口優先，只有連線、逾時或維護／截斷可切到[另一個證交所 e添富入口](https://wwwc.twse.com.tw/zh/ETFortune/dividendList)。已證實的同日同世代逾時可先走備援。兩端共用官方限速和 TLS 驗證；拒絕存取不切路。備援有獨立原文、網址、範圍與雜湊收據；錯年份、失效頁、空表或遺漏既有已結算事件不入庫。測得 2025 年 384 筆與既有原文雜湊一致；2026 年新報表 491 筆，其中截至 11/30 的 473 筆逐鍵等值，10 筆新增及 1 筆修訂均在本次截止日之後。獨立讀取回應約 1.06／0.13 秒，不等於收盤發佈耗時。

**FinLab、FinMind 的分工。** FinLab 原 owner 的 ETF 表有 4,832 筆。按跨年最終公告去重，與官方比對出 845 筆上市案例的基準日、發放日、每單位金額一致；上櫃不是同一覆蓋範圍，仍要求其官方來源。若兩個官方入口都暫時不可用，只有同一交易日收盤後的受驗 FinLab 觀測及逐鍵比對通過，才復用原已驗收的**官方**值；不發布 FinLab 原始資料、不隱藏衝突、不聲稱歷史可知時點。11/30 已登記單一精確 FinLab 表查詢，原 E 工作區的檔案系統保留線目前仍阻擋派工，沒有另開 session 或放寬門檻。FinMind 股利政策及除權息結果的 Sponsor 日分區可用原優先查詢，但當次未見 11/30 已登錄的任務，且不能以除息結果表取代配息發放／基準條款；未送未知請求。

**端到端規則。** 先讀本機正確分區及收據，只為缺少的精確鍵派工；按已發布、未知、來源逾時、權限、容量和真正的同鍵衝突分流。同一工作保留實際取得的來源、日期、單位及原件；合法來源之間才作切換。研究寬表與正式嚴格來源分段持有原鎖，在完成正式階段後釋鎖，再重驗後重建寬表；已運行的舊程序未被中止。供應端全失效時保留上版、明示落後、不補造價格或成交。完整恢復需兩交易所收盤、權益、特徵及八模式新發布，以及公網同頁讀回，不能用有資料、已登記或 HTTP 200 抵這些驗收。

**正式來源已恢復。** 舊研究工作 18:24:47 完成；原工作者 18:25:56 寫出 11/30 權益收據，26 份年報表（含 22 份已驗證舊年原文）沒有下載錯誤。正式讀回從報表選出截至當日的 384＋473 筆事件，實際網址、內容雜湊及與 11/27 條款的逐鍵相符均再驗通過。這次未採用 FinLab 代替官方原文。18:27:26 公網同頁觀察仍為 0/8 新發布（一次頁面導覽，未觀測到 503），應與已恢復的來源分開。六筆既有未能辨識為確定現金權益的 ETF 事件也沒有因下載成功改填數值。

**盤後快取也應在正確階段重試。** 17:52:36 原快取工作記錄要等來源鎖最多 900 秒，但 `TimeoutStartSec` 為 10 分鐘，18:02 被 systemd 終止。僅將 `--signal-cache-only` 的初次等鎖時間限制在 15 秒；若未就緒，保留 `waiting_source`，由原分鐘喚醒重驗，沒有放寬正式來源驗收或更改完整歷史工作的時限。18:30:18–18:30:33 實機等待正好 15 秒，原服務正常退出並寫出 `retry_owner=postclose_wakeup`。這是等鎖恢復驗收，不是訊號已發布。現行 Gateway 的已驗證程式命名空間仍保留，未重啟它。

[官方原文等值核對](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/twse-alternate-parity.json) · [實際原文隔離切換](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/isolated-real-alternate-acceptance.json) · [正式原文讀回](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/native-alternate-readback.json) · [FinLab 受驗重疊](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/finlab-official-etf-compare.json) · [248 項來源回歸](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/final-failover-regression.xml) · [151 項 Discord 回歸](../artifacts/operations/tw-daytrade-source-failover-20261130.LMYNMHbx/downstream-postclose-regression.xml)

### 11/30 晚間：八模式全部恢復，防止收盤衍生層反覆重算與日期倒退

11/30 的官方權益於 18:25:56 驗收；18:37 第一輪特徵建置因 Windows 實體剩餘容量的採樣逾期而退出，沒有採舊容量值冒險寫入。18:42 原工作重試完成第一份當日特徵。19:09:03 公網單頁觀測到第八個模式；八個模式皆有 11/30 收盤參考，無重新導覽。這輪觀測沒有 503，期間仍記到 14 個可重試的 502。22:17:57 又完成一代正式來源驗收，22:19:01～22:20:29 的八模式重新發布有獨立收據；22:39 公網 API 和 Chromium 都再讀到當日八份，不是前日快取，也不是券商成交。

18:42～22:17 的正式日誌列出 14 次 9,707,679 列完全重建（含首次）；最後一輪約 429 秒，變更集合僅含櫃買 QFII／產業、融資券標記／額度、現券及信用放空六份快照。舊排程用整片程式樹的固定摘要證明「不入模型」；無關編修就會使證明失效，且六份中的 `marginspot` 不在舊名單。新版由正式特徵讀取端執行受控名單，直接讀值、掃描或讀 schema 都拒絕這些表；下載、原文與收據仍照常更新。只有截止日相同、所有其他輸入和輸出版本通過時才重用。分區修訂必須吻合原 manifest lineage，不能把邏輯世代當成單一 Parquet 的 SHA；有日期影響時從最早改動日算起。原工作日誌新增決策理由和變更表，供下次觀測是否再次全量。

受控上線前另重現：當日已正式完成，早上下載摘要仍是 11/27；舊排程讀的是留存的 11/13 單檔 footer，沒讀到三份主檔的正式 11/30 世代，因而把本次重建選回 11/27。原排程改用收盤驗收的同一個邏輯來源讀取器，要求 TWSE／TPEx 兩個實際日期與正式階段收據相符；只有兩者皆有已採用且同日的原下載事件，才可作正式階段失效時的備援。在排程與寫入器各自保護已記錄截止日：上一版即使不相容，也不能往早的日期覆蓋。修正後在正式根目錄唯讀預檢選到 11/30；拒絕倒退的測試同時確認舊內容和收據未被改寫。

[首次公網同頁八模式](../artifacts/operations/tw_signal_phase_observer/2026-11-30/close-052901188325Z.json) · [22:39 公網瀏覽器重讀](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/browser-current.json) · [公網 API](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/public-current.json)

[原生收錄的新舊六份官方快照唯讀比對](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/real-source-plan-replay.json) 使用每份最後建置的 manifest 與早於它的可完整驗證世代；六份原始雜湊皆不同，新計畫為只更新來源收據。該約 20 ms 僅是已驗證收據的規劃耗時，**不和 429 秒的正式建置等量對比**。隔離測試另確認完整輸出值逐欄相同、原輸出 inode 及內容雜湊不變，且有日期的修訂仍觸發正確尾段，無法核對的來源與版本不走速徑。[364 項後端回歸](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/final-regressions.xml)、[54 項來源喚醒及觀測回歸](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/observer-regressions.xml)、18 項前端回歸均通過。

22:48 由原 `stockagent-tw-public-feature-reconcile.service` 執行一次完整換版驗收。22:59:43 工作成功退出；建置記錄耗時約 625 秒，原因是程式版本換版、沒有來源變更。149 個資料分區全部重用，實寫分區和有效載荷均為零；原輸出 manifest 與所有分區 SHA 完全相同。這是有意的一次完整驗證，不能說成只讀收據的日常路徑。[重驗期間的五分鐘公網同頁觀測](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/native-cutover-browser.json) 未觀測到新發布或重刷、沒有 503、維持八個模式；[正式結束後的公網 API](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/public-final.json) 再核對 8/8 及 2,172 筆 11/30 參考。正式帳本、模擬委託、當沖執行器、Discord Gateway 不更動。12/01 仍需透過原 08:29 與 08:59 公網排程確認真實 08:30 與 09:00。

23:01 再跑正式唯讀預檢時，另兩份 ETF 持股檔剛更新。原模型程式、輸出和股票清冊皆未改，但舊口徑仍會要求重建。追到共同原因：事件工作一次最多讀 256 KiB，現行特徵摘要 10.9 MB，因而對任何原料更新保守觸發衍生層。修正只為此份分區摘要加獨立 32 MiB 上限，其他摘要的原上限不變。正式短期模型只接受由本次精確讀取器建置的歸檔排除；對應 13 張 ETF 持股／季報明細／索引及原本 14 張櫃買表仍保留原文與完整收據，盤前與盤後核對只為它們跳過「模型輸入已變更」的判定。一樣的表若被另一個正式產物使用，仍由那個產物的依賴檢查負責。嚴格模型稽核分別報告模型輸入驗收和歸檔收據是否已對齊；除權息、日期、未知或實際參與的輸入不得跳過。

23:16 正式來源觀測器切到受測釘選檔（程序掛載命名空間讀回 SHA-256 `23687de92f8de9767e362a8ccfd1ad64350a3730023e73ebfd4e36b20ae65461`）。只切此服務；原始佇列存續，原生服務於 23:20:18 採用排隊的 `twse_etf_fund_basic`。23:19:33 巡檢完成再驗收，149 個資料分區又全部重用、內容雜湊不變。ETF 基本資料仍被較窄的名單排進正式衍生工作，因此最後將判定改成正面宣告讀取的欄位來源、固定表和命名規則，再與原下載器的 407 張已登錄表交集。現行正式程式只允許案內來源作特徵輸入；其餘 299 張保留為原始歸檔。分區證據、備援日曆、股利以及真正讀取的 OpenAPI 同族資料均留在模型核對內；未註冊的名稱不准走無變更速徑。正式原檔的[唯讀判定](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/live-etf-master-plan-replay.json)驗出在等價的程式世代下，此輪 MOPS 與 ETF 目錄都不需要重建特徵；這不是宣稱大型建置已結束。[這版 605 項回歸](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/declared-model-input-regressions.xml)全通過。

**正式收尾。** 綁定舊程式、正在建置的候選於 23:30 被歷史版本護欄拒絕，未蓋檔。原工作者重試後於 23:41:05 [驗收六項來源均為 11/30](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/native-final-20261130-2341.json)，正式摘要的實作 SHA 與當前受測程式相同；保留原 149 個分區，實寫 0 個，最後唯讀重檢為 `rebuild=false`。23:42 讓釘選觀測器重新載入依賴規則，兩次程序讀回的釘選雜湊一致。同一份正式收據在[隔離派工對照](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/final-live-routing-readback.json)中，六種歸檔更新均不排模型工作，五種真正依賴仍會排入；沒有向正式佇列注入測試事件。原觀測器已有櫃買內部人轉讓等晚到事件等待原鎖，不宣稱全部來源佇列已清空。

[部署後的公網 API](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/public-final-scope-v2.json) 顯示 **8/8、2,172 筆、均為 11/30**。[最後 12 分 20 秒的同頁觀測](../artifacts/operations/tw-close-eight-20261130.f9yNVjP4/final-source-adoption-browser.json) 保持 8/8、沒有額外導覽或 503；沒有觀測到新的模型發布，不列為一次新訊號的發佈驗收。當日實際由缺少到出齊的同頁證據仍是 19:09 的原觀測。

### 12/03：區分盤前漏發、盤中試算、行情新鮮度和網站讀取

- [08:30／08:45／09:00 原時點收據](../artifacts/operations/tw-dashboard-admission-20261202.21D78nWV/morning-1203.json)各為 0/8。公網不重刷、有回應，不能算成該階段有新訊號。08:30 失敗早期有 45 張官方表未更新；Windows 實體 C 約剩 24.8 GiB、低於 64 GiB，雖然 WSL guest 還有 235 GiB。修正原驗收：只有可證明的容量不足會在全量掃描前退讓，不啟動下載、不動已驗收檔，並讓原守護／timer 自行重驗。空間恢復後，原資格下載器約 09:14 自動補齊 TWSE／TPEx 當日資料；161 張原發布掃描 09:23 通過。這不代表來源事件均已套用或新盤前輸入已驗收。
- 08:45 按固定的當前引擎[隔離重現](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/futures-preopen-frozen-reproduction.json)：瀏覽器時鐘無法從舊讀取器驗證分區日曆，採集器甚至沒有到行情入口。修正使用原日曆的已完成交易日、同一實體合約的前一日收盤資料，並把嘗試結果和真正的採集截點分開。[隔離候選的實際資料讀回](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/futures-preopen-frozen-candidate.json)驗得前一交易日為 12/02、目錄 273 個標的、會嘗試兩條行情路徑；測試刻意沒有連線，也不把這次重現當成今天有期貨截點。
- [公網搶先看](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-functions.json)有八個 12/02 已驗證收盤參考；今天 09:16:58 有 1 億模式的[不可執行盤中試算](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-heads-current.json)。補上前端驗收：日期、標記、今日發布分母必須一致；曲線讀到保留版本時等待同頁恢復至目前版本，不能拿前次資料通過分鐘格。將既有不可執行試算的四模式名單改為正式啟用清單；原先來源、優先序、委託隔離仍不變。
- [12/02 公網獨立重測](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-browser.json)八模式與三基準各 270 點。[12/03 功能重測](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-functions-recheck.json)確認當時僅兩模式有今天的分鐘點，另有一筆面板狀態 API 503，同頁瀏覽無重刷。未平舊倉 458 筆仍須原交易日對帳；未改正式帳本。隔離候選或本機測試不替代原生載入、收盤後受控切換與下一交易日真實驗收。
- 09:30 原來源事件佇列清空且啟用驗收通過；這仍不代替嚴格衍生輸入稽核或任何模式的訊號交付。[當時公網實際畫面](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-preview-current.json)顯示 1 億、Multi-Basis、多基底22、V8 共四個不可執行試算；另外四個留 12/02 收盤參考，正式發布依然 0/8。
- [歷史日期 11/30 的公網狀態讀取](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-functions-final.json)仍遇到 503；[隔離冷讀](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/cold-status-fences.json)重現等索引交接時 `marks.jsonl` 改版。把可證明的世代變動歸類為原狀態服務已有的有界重試：重讀須取得新的一致版本，檔案權限、資料毀損及再試仍變動不會被視為成功。14:35 的期貨候選預檢沒有 `--apply`，不重啟引擎、不改帳本；新版公網讀取候選仍要獨立驗收。
- [09:39 公網讀回](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/public-1203-heads-0939.json)另見 Unit MGDA 在 09:32:17 遲到的正式發布；沒有用它覆蓋 09:00 的 0/8，也沒有把發布視為已執行。[75 秒同頁觀察](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/same-tab-intraday-preview-1203.json)沒重刷、沒觀測到 5xx，但該段沒有新試算，不能據此驗收版本自動切換。
- 狀態讀取另外加入經驗證的新世代直接發布：只有前後交易日、模式清單、行情、曲線及盤前資料等獨立版本都一致，且確實擷取到新提交時，才保留第一次建立的內容並以新版本鍵快取。獨立來源一起變動時仍重做。[最新隔離樣本](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/cold-status-fences-candidate.json)在持續改版下仍有一次讀取失敗；因此不能宣布歷史冷讀或公網 503 已完全消失。

#### 12/03：同版本登帳、持倉原日與日期切換

- 搶先看的「已發布」只代表模型目標。瀏覽器只利用既有帳本快照，逐一核對模式、交易日與公開訊號鍵；過期、保留或不同版本不算登帳。登帳也不代表成交。持倉和事件仍各由已提交的唯讀投影提供；模式卡將當日執行與前期未平倉分開，原交易日、狀態、筆數均保留。沒有新增輪詢、繞過來源護欄、補成交或修改帳本。
- [09:59 公網瀏覽器](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/public-opening-surfaces.json)對照八個模式、50 筆首屏與 100 筆展開結果，共 458 筆原日未平；Unit MGDA 是 1/8 當日正式發布的唯一模式，最近已確認帳本不是這一版。當時四個模式另有不可執行的盤中試算。來源收據確認 10 檔需要 09:01 行情，但本機未取得；既有歷史查詢策略延至 13:35，晚於執行器的 13:20 回放進場截止；此路徑只能供獨立盤後重算，不能追回原開盤時點。
- [初次完整公網驗收](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/public-full-functions.json)顯示切換日期時先等待舊請求 15 秒，之後才發出新日期。修正讓不同日期中止被取代的讀取，維持原日期及提交版號校驗；新的瀏覽器驗收要求歷史總覽、曲線、訊號篩選同日，返回最新則確認狀態也已切回。[隔離完整回讀](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/isolated-calendar-exact.json)和[新版公網驗收](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/public-full-after-calendar.json)均通過日期切換；後者該項 9.41 秒，18 項通過、9 項缺少資料證據（不算通過），沒有失敗、5xx 或額外導覽。這不是清空快取的冷啟動證明，不能宣稱所有公網 503 已消失。
- [歷史正向對照](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/public-historical-control.json)核對 12/02 的訊號篩選、持倉與鍵盤操作，亦重現 11/30 的歷史訊號 503 和換頁故障。舊公網 API 每頁可驗證，但沒有支援一次讀取整個同版視窗；現行網頁改為分頁單獨驗證、互換顯示，只有後端支援整窗承諾時允許合併。[10:13 公網事件測試](../artifacts/operations/tw-dashboard-live-paper-20261203.qqtpt1tJ/public-event-navigation.json)以同日 2,334 筆事件驗證從第一頁切到第二頁並回到第一頁，未重刷。同時搶先看已是 2/8 正式、4 個試算、2 個仍為上日參考；兩份正式訊號在最新快照中尚未登帳。官方來源觀測器 10:12 已套用 TDCC 遲到來源，但盤前嚴格稽核不因此算為通過。
- 正式 `stockagent-public-nightly-acceptance.timer` 21:45 沿用加強後的檢查；下一交易日三個開盤階段沿用既有公網觀測器。缺少發布、舊倉原交易日未對帳、缺分鐘或資料逾期都繼續報告未驗收。後端保留跨日狀態的修正留在受測源碼，公網目前以已上線的頁面和已確認的快照顯示，不把 UI 更新宣稱成後端已換版。

#### 12/03：狀態冷讀、精確補件與盤後對帳

- **先驗同一代來源，再用索引。** 舊日總覽每次從原檔解析約 59 萬行，而已啟用的歷史索引只涵蓋委託及成交。將未封存的 `marks`、`benchmark_marks`、`events` 納入原 14:31 維護器；固定已索引來源與讀取版本，發生增量時只在原前綴 SHA-256 核對後追加。原檔改寫、截短、僅偽造回原 mtime 或索引毀損則重建或拒絕，不能回舊資料冒充。用同一批正式來源、隔離索引讀回 11/30 三種日誌逐列相等，[合計約 6.31 秒降至 0.25 秒](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/native-catalog-ab.json)；診斷日誌固定後綴亦有[等值結果](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/opening-diagnostics-fixed-suffix-ab.json)。這不是整頁或已部署成績。
- **自動分辨「還不能取」和「取得後仍未驗證」。** 既有每分鐘 guardian 用同日且自洽的收據核對標的、當日來源時窗和入場截止；13:35 歷史取價在 13:20 進場截止之後，只能供盤後驗證。[11:30 守護快照](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/guardian-checkpoint.json)顯示兩份遲到發布所需的 14 檔仍缺分鐘證據，0/8 當日訊號已登帳。[14 個精確股票×交易日分區](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/finlab-minute-gap-handoff.json)已登記到既有 FinLab 下載器；[本機收據及逐筆衍生備援讀回](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/finlab-minute-evidence-now.json)也是 0/14。FinLab 的當日 `tw_minute` 工作最早收盤後才可執行，仍須通過原發布、配額、完整性及容量處理。永豐仍由原排程執行；FinMind 當日對應分區未見原工作登記，沒有另開請求。盤後估值維護可用未來完成的證據補點，不能把缺的分鐘、遲到的訊號或有價的日線寫成成交。
- **先以同一提交讀取盤後候選，再用現行護欄套用。** 舊研究餘倉的唯讀規劃曾因盤中狀態換代讀不到一致世代；改按既有的提交確認捕捉資料，確認無效不得退回舊讀法，正式套用仍嚴格重讀與重算。[11/30 兩筆 3691 候選](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/native-close-plan-readback.json)按同日官方收盤價 125 與原費率驗證，未套用。其餘四模式的 456 筆屬 11/27，同日價證據不等於永豐模擬終態；六個模式的 458 筆仍待終態與沖銷對帳，原帳本完整保留。
- **驗收與上線分開。** [11:08 公網瀏覽器](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/public-baseline.json)21 項通過、6 項未觀測、1 項失敗（11/30 日期切換曲線未在期限內讀完）；[11:22 複測](../artifacts/operations/tw-dashboard-full-recovery-20261203.DEouKWTe/public-closed-grid.json)仍見 12/02 歷史總覽 503 後恢復，不能計作 270 點驗收。正常的服務、正式訊號已發布、訊號登帳、永豐回報及公網全功能各自判定。歷史讀取修正版尚未切正式版：須有同一候選、同一來源版號的獨立冷讀證據，並避開監控中的交易階段。當日分鐘及基準驗收走 14:31 原維護器，公網全功能走 21:45 原巡檢；未通過仍會報錯，不以保留上版或預熱成績判成功。

#### 12/03 午前續修：開盤資格優先、首根有量棒與原日沖銷核對

- **先有合格輸入才會登帳。** 原交易引擎 08:59–09:03 多次回報 `TWTradingUniversePending`。原下載器於 [05:34:28 看到兩份 12/03 官方資格](../artifacts/data_refresh/tw_day_trade_eligibility/runs/20261203T043211525403.json)，但未通過本機落地；[成功那輪](../artifacts/data_refresh/tw_day_trade_eligibility/runs/20261203T073605672823.json)另等共用寫入鎖 422.14 秒、下載處理 78.53 秒，到 09:13:58 才驗收。09:06 的鎖持有人為 08:30 全量更新。原 watcher 現在在排鎖之前先記錄已觀測的官方雙源日期，盤前全量更新只對同日、同來源樹且新鮮的等待收據先讓出原寫入路徑。單日資格下載也不再要求不存在於該請求內的前一日區間驗證；跨日範圍、原雙源資料日期、活躍清冊和時間窗護欄維持原規則。這修正排程互等，不能改寫錯過的開盤。
- **兩個原下載 owner，零新連線的派工。** 保留原 14 檔 FinLab 優先需求，另將[同一批精確日鍵](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/shioaji-priority-handoff.json)排到永豐原下載器當日清單前段；只重排同一組工作，不增連線、不擴範圍、不改來源限速。原維護器 14:31 後或來源收據更新時仍重驗估值；已核對原回放用 09:01 有量棒，若缺則在第一個合格的有量分鐘才進場（測試例 09:03），保留原訊號、實際棒時鐘與模擬旗標。缺棒不當零量、不借價回填成交。獨立盤後唯讀驗收於 15:15 核對來源、產生候選、檢查公網八策略與三基準各 270 點；它不呼叫正式帳本套用。
- **458 筆按原日重核。** [原帳本 ACK 綁定的讀回](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/prior-terminal-join.json)驗 11/27 的 456 筆與 11/30 的 2 筆，均有同日官方價格。既有日誌中有 20 筆部位曾部分減倉，原 47 列減倉保留；在該次檢核涵蓋的正式帳本範圍，沒有這些剩餘部位的終態或已歸屬的永豐成交。兩份 11/30 假設結算候選不算成交、未套用，也沒有變更六個模式的原持倉。
- **隔離版本才可上線。** [第一個凍結讀取器](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/candidate.json)只含入口世代錯誤重試、raw 日誌索引及恢復工具。其 [11 個測試失敗](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/reader-tests.json)在[現行公網版本也全部重現](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/reader-regression-baseline-control.json)。盤中第一次來源擷取因年曲線來源在讀回時換版而拒絕，尚未進入空快取瀏覽器；另有 [12/03 同頁觀測](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/public-before-close.json)仍是 2/8 遲到發布。22:10 排程使用獨立空快取重測；只有凍結版回歸、兩次同來源瀏覽器及原部署門檻均通過，才允許切換公開讀取器。12/04 原 08:29、08:44、08:59 觀測器已排程，自開盤階段前在公網同一頁觀察，未發生的實測不列為已通過。
- **第二個凍結版已排除 11 項相容缺口。** [新凍結回歸](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/reader-v2/reader-tests.json)390 項全通過：復用有界明細視窗、同版本狀態切換與最近事件；舊倉原日保留，當日不冒出舊成交。只更新必要公開讀取成員，未附帶工作樹的券商欄位、其他策略或服務修改。22:10 任務已換成這個通過回歸的版本，仍要實際取得兩份冷讀成功收據才可部署；公網與當沖引擎此時未重啟。

#### 12/03 盤後續修：零金融活動的重啟也能證明曲線連續性

- [15:15 原下載器收據](../artifacts/operations/tw-opening-ledger-recovery-20261203.eQmlrbJ3/postclose-151554/checked.json)驗得 14/14 檔都有當日 09:01 正量棒，沒有改用較晚的分鐘，也沒有用缺棒補造成交。手動回放與原排程共用缺價補件：Factorized 缺 2313、6213；Unit MGDA 缺 2332、6272、8466 的合法漲跌停，已用[原 FinMind 優先佇列](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/finite-price-limit-handoff.json)登記。其餘六模式的[獨立金融候選](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/after-source-handoff/batch_receipt.json)仍被未對帳舊倉擋住。
- 200 萬與 Projection L1 的重啟前後帳目逐欄相同；原演算法卻要求新引擎先有一筆金融提交，造成無新成交便無法證明延續。新版只對**非可執行估值**接受同版 durable ACK、原決策精確位元組與其後無該模式的金融列；任何帳目或世代差異仍拒絕。兩個[隔離候選](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/quiet-carry/readback.json)各 270 點、各有 150 點由最後可驗證價延用；19:03 由原估值服務發布曲線，未改金融帳本。
- [公網同頁](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/public-grid-1203-after-valuation.json)從 5/8 改為 7/8 條策略完整，三基準各 270 點，未重刷、該次無 5xx。驗收器現在即使失敗也會保留每條曲線的點數，重複的 270 筆不是完整格。1 億模式的 2431 [有正式暫停交易與股份更換事件](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/missing-curve-account-fences.json)，待會計與來源核對，沒有硬補。12/02 [對照日](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/public-grid-1202-control.json)八模式與三基準均各 270 點。
- [發布後再次讀回舊倉](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/prior-terminal-after-valuation.json)：11/27 的 456 筆和 11/30 的 2 筆皆有當日官方收盤價，[永豐 canonical 模擬事件庫](../artifacts/operations/tw-postclose-ledger-verify-20261203.xZR2mHW5/broker/canonical-report-counts.json)與正式帳本皆沒有可歸屬的終態成交。保留 458 筆，不把官方價格當作沖銷回報。

#### 12/03 晚間續修：停牌的舊股估值與精確範圍回放

- **2431：停牌不是換股，也不是成交。** [原始申報與證交所對照](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/2431-issuer-source/pre-exchange-schedule.json)確認舊股在 12/03 停牌、12/11 為換發基準日、12/14 為新股上市日。原帳本 2,000 股以 12/02 最後具量的 7.91 元收盤估值，與原下載器最後分鐘一致，不先換發、不認列現金或成交。[獨立核算](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/100m-private-independent-audit.json)與[原曲線發布收據](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/100m-final-chart/chart-publication.json)各驗證 09:01–13:30 共 270 點。兩次拒絕發布的根因經[同一原生世代比對](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/100m-native-position-quote-boundary.json)定位為 434 筆的 `last_quote_at`、`last_mark_at` 更新；估值曲線比對只排除這兩欄，金融／重啟護欄未放寬。
- **回放與登帳分開。** 原 FinMind 已交付並驗證 2313、6213、2332、6272、8466 五檔 12/03 有限上下界；以需要整張委託的精確補件範圍重用收據，不把 0 股目標列為必要補件。[Factorized 候選](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/replay-corrected-executable-scope/tw_day_trade_factorized_scale_separated_cash/replay/ledger_repair_manifest.json)與 [Unit MGDA 候選](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/unit-proof-debug/ledger_repair_manifest.json)均各 270 點；Unit 另重讀了 12/02 原撤單事件證據。其餘六模式的[458 筆舊倉](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/prior-458-final-readback.json)仍無可歸屬終態，不補造成交、不部份套用。
- [19:28 公網讀回](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/final-public-grid-20261203.json)確認八策略、三基準各 270 個唯一分鐘點，同一頁未重刷、未觀察到 5xx，估值說明可見。這是足量曲線，不是全模式金融候選或次日盤前驗收。
- 22:10 已由 `stockagent-tw-cold-reader-v3-20261203.timer` 接續，取代原 v2 單次排程。公網儲存監控曾先發布三個不重疊檔案；[新驗收入口](../artifacts/operations/tw-suspension-curve-verify-20261203.kbQlQQqA/qualify_cold_reader_v3.py)保留實際已運行的三個檔案，只疊加上一版審過的四個讀取器變更。當時實際底版、精確回歸、兩個獨立空快取、同一來源世代與公網讀回均需驗證；不合格就不切版。12/04 三個原觀測器仍分別在 08:29、08:44、08:59 開啟同一公網頁，實測尚待時點發生。

#### 12/03 晚間：458 筆原日補算與 08:00 換日

- 11/27 四模式 456 筆不是「已知永豐成交漏登」。14:31 的原下載收據取回 11/26 檔，11/27 正確收盤證據隔日才有留存，跨日後原收盤流程不再處理舊倉。11/30 的 200 萬與 Projection L1 各一筆 3691，帳本明記收盤分鐘量證據缺失。原交易日逐筆查無可歸屬券商模擬終態；保留 47 筆已記錄的部分減倉。[三份原日方案](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/prior-close-source-plans.json)以同日官方價為依據，3691 的收盤分鐘量證據與限價另行核對，費用依各自契約。官方價不能代替成交回報。
- [隔離補算](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/prior-close-rehearsal.json)六模式各有 270 個正常分鐘，費用與損益逐筆用固定小數獨立核算，原分鐘及成交保留；13:30 是帳務歸屬，實際補算時間另記。原工具現在可將三份獨立計畫共用一次壓縮備份及隔離副本，全部驗收後才整批交換。容量改按封存尾端、實際寫入區及保守開銷估算，而非把稀疏前綴算作第二份配置。[正式容量檢查](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/closing-batch-capacity.json)顯示 C WSL 5% 和 E 既定保留額仍不符合；未套用、未部分發布、未清理、未重啟引擎。
- **08:00 只切顯示日。** 以官方交易日曆為準；跟隨最新的已開頁籤在自動讀取時換日，自選歷史日期保持不變。08:00 仍顯示可驗證的前一交易日收盤參考，不列為新訊號。08:30 盤前、08:45 期貨、09:00 現股的生成、執行與護欄皆不變。四個觀測器在各邊界前一分鐘開啟公網，保留原頁、HTTP 回應與各模式的實際可見時間；未發布不填虛構延遲。
- 22:10 已換由 `stockagent-tw-cold-reader-rollover-20261203.timer` 負責。它以 v3 已審閱讀取器為基礎，[精確凍結版回歸](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/cold-reader-v4/20261203T112956Z-ccacc9c24798/reader-tests.json)通過 391 項，且原生預檢讀回 8 模式；只有雙冷讀皆核對同版及同來源才切換公網，並重驗 12/02、11/30。20:08 [實際瀏覽器基線](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/public-rollover-dom-baseline.json)仍顯示舊版 08:30 換日，當天盤後 8/8 可見、該次無 5xx。這不是今晚部署或明早四個時點的驗收結果。

#### 12/03 晚間續辦：以固定 D 備份與最新提交增量避開重複副本

- C 缺口來自寫第二份活動訊號尾端，E 缺口來自按此未壓縮尾端預留。21:20 [已固定原生提交 `692874`](../artifacts/operations/tw-prior-close-D-recovery-20261203.JxibcE99/capture.json)，核對 179,939 個成員及完整訊號串流雜湊。備份用隔離的稀疏投影重用原不可變資料段；不更改或截斷正式訊號檔。21:22 E 的原安全額度預檢通過，開始封裝 33.80 GB 的實體成員；租約上限 38.60 GB（原估 119.94 GB），E 的 64 GiB 與 C WSL 的 5% 保留線均不變。這不等同容量回收或獨立還原。
- 正式接管順序：固定封裝進 D 私有庫 → 只從 D 讀回封裝與成員雜湊，獨立重建全邏輯訊號並驗原帳目 → 對照仍在服務中的基底 → 以 D 的小增量保護停止寫入後的最新提交 → 先在隔離還原副本新增同批 458 筆非成交紙上結算 → 核對原生版本可讀、各原日各模式 270 點和損益 → 整批落地並用新原生 ACK 驗收。保留 C 原帳本、原成交與原保留額；D 發布、還原、整批套用及重啟讀回各有獨立收據。切換避開 22:10 公網雙冷讀時段。
- 21:22 公網底版的獨立換版只帶入 `storage_progress.py`。同 22:10 門檻保留這份已上線變更，並以[新底版凍結驗證](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/cold-reader-v4/20261203T132145Z-91b06f1a324b/reader-tests.json)取得 391 項通過；仍待兩次指定時段的真冷讀。21:33 另讀公網即時快照：8 個模式、458 筆舊部位；還原與紙上結算均未完成。

#### 12/03 22:10 公網冷讀復原與長期巡檢

- **換版失敗不是數據缺失。** 22:10 的工作把維運入口放進公網服務的凍結環境，該環境刻意不含部署及瀏覽器驗收模組。搬出維運入口後，公網程式仍在指定凍結環境執行；兩個瀏覽器各用空應用快取，且共用一份核對過的原生資料世代。[兩次獨立冷讀](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/cold-reader-v4/20261203T132145Z-91b06f1a324b/cold-reader-recovery-t_uwbezl/qualification/qualification.json)各 34/34；[實際上線](../artifacts/operations/tw-prior-close-rollover-20261203.XWOpDrNt/cold-reader-v4/20261203T132145Z-91b06f1a324b/cold-reader-recovery-t_uwbezl/activation/activation.json)只切公網讀取器，未因這次部署改帳本或重啟引擎。下次經審閱的 `read_recovery` 候選可由原部署入口配對 `--qualify-cold <新操作目錄> --positive-session <有明細的歷史日>` 執行。冷讀驗收後、重啟前會再次比對來源，來源若變更要重新驗證。
- **介面、資料、會計分開巡檢。** [22:33 公網瀏覽器巡檢](../artifacts/operations/tw_public_nightly_acceptance/20261203T223337095077.json)通過 34/34 項、觀察 83 個 API 回應，無 5xx 或整頁重刷；包括搶先看、訊號與持倉、日期篩選、歷程事件、曲線與裝置排版。12/03 公網八策略及三基準各有 270 個唯一分鐘點，估值沒有改作成交。全年訊號明細首屏約 16.27 秒，仍須改進。無 08:30 新訊號時，只有明白顯示該日 0/8、零資料列，且無殘留分頁，才能通過「畫面正確」；來源及原定時點的業務驗收仍不通過。
- **補資料走原 owner，只在新證據出現時重算。** SITCA 官方基金資料有一筆缺受益憑證類型、三欄以 `-` 表示沒有觀測的佔位列；原檔及雜湊證據保留，未轉成零或猜測類別。原下載器已處理並錄得 [161/161 個來源、零待套用事件](../artifacts/data_refresh/tw_public/events/latest.json)。盤後補算以資料版本和金融證據版本作為重試依據，新訊號、委託或回報可喚醒，純估值或心跳不會觸發重算。沒有新增金融資料的批次不動正式成交。
- **長期檢查沿用既有排程。** 可用 `bash scripts/run_tw_day_trade_unattended_guardian.sh --no-repair` 查看本機守護狀態；既有每分鐘 guardian 另驗原生收據、來源、時鐘、按原日未平倉、補算器與作業排程。公網的完整瀏覽器檢查走 `stockagent-public-nightly-acceptance.timer`。12/04 的 08:00／08:30／08:45／09:00 已各自排定同頁觀測：08:00 查換日及前日八份已發布收盤參考，後三階段只認當日該階段新訊號；皆要驗原頁、HTTP 與每模式顯示時鐘，不把當晚驗收或已排程視為真開盤通過。
- **仍需金融或現場驗收。** 12/03 的三個原定新訊號時點未通過，遲到試算不補記為準時發布；舊 458 筆須先通過 D 獨立還原、正式帳本綁定和按原日的紙上結算驗收。期貨入口候選通過[凍結引擎與 Discord 分角色測試](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/futures-per-native-role-20261203.json)，以及[已落地資料的下一交易日時鐘探測](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/futures-next-causal-inputs-20261204.json)；後者不呼叫券商，不是 08:45 市場實測，剩餘無前收錨點的商品不能假裝有價。正式切換仍需舊倉結清及原生安全審核。
- **全年長尾有量測，不把熱快取算作冷讀。** 同一份私有 checkpoint 的[凍結版逐段量測](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/annual-profile.json)保留 466,660 筆總量、相同的 100 筆首屏及列序雜湊；冷程序花約 16.14 秒投影、7.30 秒彙總、5.75 秒組頁，等值頁面命中程序快取時組頁約 97 毫秒。這是在備份同時運行的本機讀取樣本，不是對公網的速度承諾。[四個 Polars 執行緒的探測](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/annual-profile-tuned-polars-4.json)結果相同但冷讀沒有穩定變快，故未調降正式服務的執行緒。每日報表分開保留邏輯操作與首位元組時序，不把 UI 已顯示歸因為資料準時抵達。
- **容量延期沿用原服務重試。** 12/03 總經原始發布文件本身已經通過稽核，但嚴格衍生建置將 `capacity_sample_pending` 回傳 75，調用它的兩層程序原本各自報成通用 exit 1，讓原生 `RestartForceExitStatus=75` 不生效。現在只保留該建置的 75 並放開寫入鎖，不跑依賴的研究產物、不把舊輸出視為成功；真正的下載或內容錯誤仍失敗。另見[研究平台批次](../artifacts/data_refresh/tw_public/research-platforms/latest/download_report.csv)、[政府清冊批次](../artifacts/data_refresh/tw_public/catalogs/latest/download_report.csv)、[官方研究報表批次](../artifacts/data_refresh/tw_public/official-research-reports/latest/download_report.csv)的合計 190 次工作區容量延期，與當沖每分鐘來源觀測分開；這些另外由原排程重跑與驗收。
- **Discord 解除鎖等待後，補驗那一次維護。** 23:00 原維護遇到 TW 公開資料正寫入；23:06 原重試器已知來源及產物沒換版，卻因此跳過最近一次未完成的維護。新控制器只對確切的「等同一個來源寫入鎖」狀態重新派工，解鎖、時間窗口與既有五分鐘合併規則仍適用；資料未就緒或真正模型錯誤不會冒充這種等待。[舊版與新版凍結對照](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/discord-writer-unlock-frozen-ab.json)的失敗從 3 降為 0；[正式執行收據](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/discord-writer-unlock-live.json)證實 23:09 原重試器派工、23:11 快取及歷史分別 8/8 完成、沒有延期。維護啟動器從工作區讀單一入口，模型及其他匯入留在現行 Gateway 的凍結來源，不需要重啟 Gateway。
- **對帳之後才重新做期貨引擎預檢。** [22:49 唯讀預檢](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/engine-futures-2249-flat-preflight.json)因原 458 筆部位及 104 筆終態尚未通過驗證的委託拒絕部署。已接續[正式對帳後唯讀預檢](../artifacts/operations/tw-dashboard-priority-20261203.zipx7Zip/futures-after-settlement-preflight.json)，它等獨立 D 還原以及正式批次的新 ACK 才檢查，不會自行重啟。

#### 12/04 盤前：換日、搶先看和正式帳本獨立驗收

- **根因與線上修正。** [08:00 的實測](../artifacts/operations/tw_signal_phase_observer/2026-12-04/rollover-235902046745Z.json)同一頁已換成 12/04 且 HTTP 27 次無 5xx，但 0/8 顯示前一交易日收盤參考。瀏覽器換日改為 08:00，後端仍以 08:29:59 試圖回查「換日前」；它得到今天，嚴格拒絕錯誤的昨收日期，因而失去全部參考。公網發布器改從同一換日常數推導換日前時點。08:13 [實際上線](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/activation/activation.json)只切公網讀取，未改帳本、Discord 或引擎；[原頁公網讀回](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/activation/public-grid-reference-clock.json)確認 8/8 份 12/03 收盤參考（2,378 列）和 8 個模式的狀態，458 筆部位仍標原始交易日。
- **校驗不能找同一個假設背書。** 核對凍結版與公網後端真實交易日時鐘，驗證八個模式身分、前一交易日、不可執行標記及提交狀態；原 08:00 失敗收據保留。Discord 下一版改由官方現股清冊直接判斷當日與已完成的前一交易日，不讀瀏覽器換日時鐘；遇到尚無實際歷史證明的排定交易日就不跳到更早。單元測試含週末補交易、日期切換、證據缺失和提交前重驗；此處不把工作區修正當作 Discord 已部署。
- **自動驗收及恢復各有證據。** 用 `bash scripts/run_tw_day_trade_unattended_guardian.sh --no-repair` 查排程、來源、時鐘、引擎和帳本的差異；原 `stockagent-tw-signal-phase-*` timer 用公網同頁比較 08:00 舊參考、08:30 新盤前、08:45 期貨參考和 09:00 新開盤，不拿已載入或舊資料當成功。D 槽獨立還原已通過，但 458 筆批次在停機後的再綁定失敗，舊引擎已恢復且未套用；下一輪要在停機後區分可變操作檔與金融資料，以新增的獨立還原及提交核對放行，不能直接跳過變更的檔案。
- **08:30 真實觀測。** 第三輪官方資料重驗在 08:26:42 通過，161 個來源版本同時核對，無待套用；第一輪受容量樣本失效延期、第二輪受來源套用阻斷，兩輪失敗不能被第三輪改寫。[同頁實測](../artifacts/operations/tw_signal_phase_observer/2026-12-04/preopen-002901093983Z.json)取得 8/8 新盤前訊號，08:30 到顯示 1.896–27.070 秒，發布到顯示 0.541–1.007 秒，零重刷及零 5xx。Factorized CPU 附件重準備 1.654 秒，隨後持有模型時段到發布的冷路徑 17.367 秒，不能當作單獨 GPU 耗時。下一版冷修復先服務較輕模式，並把模型通道、CPU 組頁、來源重驗及發布分別紀錄；交易日之前仍要測冷路徑、不可移動訊號的正式開始時點。
- **面板期間與訊號價格日是兩個日期。** [12/04 盤前公網操作](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/public-morning-functions-dated-20261204.json)24 項通過、四項今日分鐘圖盤前無證據；[明選 12/03 的同頁曲線驗收](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/public-morning-closed-curve-readback.json)八策略與三基準各 270 個交易分鐘，顯示盤後估值來源、不冒充成交。驗收腳本分開面板顯示日與搶先看訊號日；估值驗收直接選日，不要求該日一定存在於成交日期清單。
- **已知長尾與啟動觀測。** 12/01 的單日歷史第一次在 8 秒前未收到回應，重讀 HTTP 200、約 0.65 秒並有八策略各 270 點；只證明資料存在，不把重讀算成冷讀改善。08:45 調查新增「收集已開始、未有終態」的原生收據，仍只有已驗證的早段首筆和同合約基準才可能令價格來源通過；啟動狀態不算價格或訊號。這項原生收據改動未在開盤前切換引擎。
- **08:45 已找到真正阻塞。** [原生唯讀驗收](../artifacts/data_refresh/tw_public/futures_preopen_gate/runs/20261204T084602875734.json)未找到開盤切片；[公網](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/public-futures-fallback-readback.json)確實顯示期貨版 0/8 並保留八份 08:30 訊號，不會冒充期貨首筆。正式舊版的 08:29:59 UI 時鐘回查顯示日為空，原因是舊版不支援現行交易日曆的分區收據，所以期貨收集器在訂閱前就返回。[同一時間、同一資料的凍結對照](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/futures-calendar-and-attempt-role-qualification.json)確認新版能讀到 12/03，四個原生回歸測試通過。額外收據分段記錄日曆、清冊、前收、共用連線、訂閱及首筆等待。這是候選驗收，不能改寫今日錯過的 08:45，也仍需原生受控換版。
- **09:00 現股不能以盤前綠燈代替。** [08:57 預檢](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/preopen-final-independent.json)官方資料、八模式最終暖機與永豐 2,328/2,328 合約探針皆就緒，但兩舊倉模式被原生就緒護欄拒絕。[開盤來源與原生稽核](../artifacts/live/tw_day_trade_simulation/opening_audits/2026-12-04/coverage_summary.json)顯示三路合併真正首筆在約 22.015 秒到 50%，約 72.930 秒到 56%；Factorized、Unit MGDA 1,000 萬分別在 09:00:23.186、09:00:36.175 原生登記，首筆紙上模擬成交分別為 09:00:27.193、09:00:37.663，不是全量或永豐實際成交。六個模式沒有原生登記，未改舊帳本。
- **拆開訊號與會計通知的故障範圍。** [開盤公網觀測](../artifacts/operations/tw_signal_phase_observer/2026-12-04/opening-005901797990Z.json)原頁其後看見 2/8，但搶先看與通知曾有 503，不據此填推定的逐模式首次顯示時間。搶先看版本改取已發布指標與清冊，不讀帳本歷史；通知僅在捕獲確切的紙上資料版變動時略過不可信的歷史版本，仍通知已發布訊號。[凍結回歸](../artifacts/operations/tw-dashboard-opening-20261204.aYbkmIMt/public-signal-503-isolation-frozen-tests.json)驗證同一連線可收到兩版訊號、暫缺歷史仍有通知。尚未切公網；正式持倉、事件與明細的讀取競爭是另一條路，不能宣稱已修。同樣不以盤中試算替代正式成交：只對具有效持久 ACK、同日新鮮時鐘且完整的模擬帳本放行特定舊倉狀態的不可執行試算，其他 critical、過期或分歧狀態仍拒絕。

#### 12/06：中斷後按來源、帳本與公網分開復原

- **不能以日期範圍代替成交日證據。** 12/04 09:19:39 是該次 WSL 開機最後的日誌，未觀察到正常收盤；下次開機記錄已是 12/05。官方 TAIEX 請求範圍原宣告到 12/05，實際最後只有 12/03，不能據此把缺的 12/04 當作非交易日。日曆現在在尾端用獨立官方排程確認休市；排定開市但沒有實際索引資料時保持待查。原下載器重取 TAIEX 和上市／上櫃官方日資料後，確認 12/07 盤前對應 12/04。原完成日 finalizer 也要在取得共享及寫入鎖後重新核對兩個原始收盤日期；舊工作不可以用歷史收據占住更新後的源資料開始重建。
- **掛載身分與容量各自驗證。** 來源 owner 的隔離環境看不到 E 卷，E 的空掛載點與 C 上的官網資料同 `st_dev`。只有真的掛載才合併容量取樣；C 的官方 collector 照原實體空間護欄通過，真正要求 E 的工作仍不得寫入 C 代用目錄。分鐘曲線 `.path` 在開機時因 FinMind 掛載未就緒失去啟動工作。既有 guardian 現在分別查 timer 和來源收據觸發器，只重新啟動已啟用且確定不在轉態的 `.path`，等下輪獨立觀察後才算恢復，不重啟當沖引擎。
- **報錯文字不是資金、部位或成交。** 200 萬、Projection L1 的原始決策和重啟後提交相比，唯一差異是 `readiness_error` 監控描述。歷史估值比對現在排除該文字，仍核對已持久提交、原始日誌尾段及全部部位、費率和資金欄位；不修改正式損益、成交或盤前驗收。兩模式經原曲線服務發布後，[公網指定日期驗收](../artifacts/operations/tw-day-trade-weekend-20261206.uLYGWbMo/public-dated-final.json)讀回五個模式各 270 點、有估值說明、原頁未重刷、無 5xx；其餘三策略和三基準沒有通過。
- **可觀看不等於完整。** 469 筆依 11/27、11/30、12/04 各自建成原日紙上結算方案（456＋2＋11），先前 D 副本不等於本次完整原生世代；未套用，不是券商回報。公網通知隔離候選以實際運行的版本為底，通過 12 項凍結測試，但重啟後的曲線冷讀未在瀏覽器限時內對齊，因此按原流程退回前版；保留前後證據，不能把測試通過或退回後可達當作新版本上線。詳細狀態由 `stockagent-tw-day-trade-unattended-guardian.timer`、正向歷史控制日的公網驗收及交易時段的同頁觀測分別記錄。

#### 12/07：即時優先、資料世代與八模式持續驗收

- **即時優先由請求類別決定。** 自訂 90% 是永豐歷史查詢的上限，不是即時當沖的上限。每筆歷史請求（包含 K 線重試、逐筆備援和舊開盤回放）在等待共享節流後，用原帳號計量與流量收據的同一份樣本驗證；已到上限或計量不明就保留缺口，不送出請求。即時快照不串行等待用量觀測；不改券商本身的查詢、權限、訂閱或連線規則。上限是新請求的觀測式准入，不預稱已知每筆還在途的回應會用多少流量。盤後補歷史仍優先讀已驗證的本機下載器資料。
- **每分鐘檢查業務狀態，分開驗八個公網 API。** 原 guardian 檢查狀態、通知、已發布訊號、即時快照、事件、訊號明細、持倉與分鐘歷史；逐項記下日期、版本、回應時間與是否沿用上一份提交。穩定時約每五分鐘抽測公網；失敗時下一輪重查，不另外啟動一個下載器或交易程序。能顯示、及時出訊號、已提交模擬交易及 270 點齊全是四個不同的結果。可唯讀檢查：`bash scripts/run_tw_day_trade_unattended_guardian.sh --no-repair`。
- **12/07 原定時點。** 08:00 在同一頁顯示了八模式的前日參考。08:30、08:45、09:00 均未取得原定八模式訊號；09:00 觀測有五次 HTTP 5xx。第一輪 08:30 缺上游官方文件，161/161 份來源於 09:42 通過原流程；衍生工作第一次又因共用 `working_parquet.py` 在工作中更新被拒絕，未混寫新舊資料。原服務重新載入後於 09:57 建成 9,717,240 列，[10:06 通過嚴格稽核](../artifacts/data_refresh/tw_public/0830/latest.json)，收據仍標記未達 08:30 截止。08:45 沒有可驗證的期貨首筆切片，也保留原失敗。
- **同頁實測與持倉分界。** [09:56–09:57 公網](../artifacts/operations/tw-8mode-20261207.UlCMXUND/current-preview-public-browser.json)顯示兩模式遲到發布，另四模式明標不可執行試算；無整頁重載、觀測無 5xx，期間未有新訊號版本，故不能宣稱驗過本輪的更新時延。Factorized、Unit MGDA 仍各缺 2、8 檔可驗證的開盤分鐘價量；資料與回放未通過不寫成已成交。200 萬、Projection L1 的盤中試算須同時換入 Discord 的清冊生產端及公網的清冊／通知／顯示讀取端；仍要有同日、具持久 ACK 的安全帳本才能發非執行試算。
- **補件只登記缺少的資料。** 用原引擎的首版訊號、當日資格和整張尺寸計算[十檔確切缺口](../artifacts/operations/tw-8mode-20261207.UlCMXUND/late-open-minute-worklist.json)，不是把公開表格所有非零列都排去下載。[原 FinLab 優先意圖](../artifacts/operations/tw-8mode-20261207.UlCMXUND/finlab-daytrade-0901-priority-receipt.json)僅該日十個股票分區，當時零來源請求；14:33 起由原分鐘入口在既有帳號鎖和來源護欄下派工。FinMind 全市場 K 線仍由原排程續接。收到資料後須核對單位、時間和觀測量；沒有 09:01 棒，須先核對第一根有量棒的實際時間，不能拿策略權重、最新買賣盤或日 OHLC 冒充開盤分鐘成交。
- **正式交付順序。** [公網凍結版 46 項](../artifacts/operations/tw-8mode-20261207.UlCMXUND/public-preview-qualification.json)及 [Discord 凍結版 62 項](../artifacts/operations/tw-8mode-20261207.UlCMXUND/discord-qualification.json)通過。14:15 公網先用可證實有歷史明細的日期做公網驗收；14:40 Discord 只在公網已通過後進行程式接管，且啟用原底版與原生 ACK 護欄。公網和 Discord 各有當天有限重試時點；不重啟模擬引擎、不改成交及持倉，不把排程當成上線。下一交易日仍用原四個同頁觀測器驗收。
- **原日對帳與獨立還原。** 正式引擎已按自己的生命週期處理 12/04 的 11 筆部位，這些較晚的處理實際時鐘保留。其餘 458 筆[已在同一份正式讀取世代逐日核價](../artifacts/operations/tw-8mode-20261207.UlCMXUND/prior-date-plan-readback.json)，其中 456 筆屬 11/27，2 筆屬 11/30。原成交不改；沒有同一金融世代的 D 獨立讀回，不套用。12/04 的 Factorized、Unit MGDA 及大台基準仍分別只有 19、19、0 個可讀分鐘點；不要用插值、空缺置零或把今天的沖銷回寫成當天成交。沿用原分鐘來源與曲線 owner 重試。

### 12/08：原定時點、全年曲線、及可恢復的期貨來源

- **原定時點。** [08:30 收據](../artifacts/operations/tw_signal_phase_observer/2026-12-08/preopen-002901199714Z.json)記錄八個模式、同一頁、無 HTTP 5xx；08:00 前日參考僅七個。08:45 原生引擎回報 `stock_lane_deferred: cash_work_pending_or_unverified`，現股保留共用連線，未產生期貨切片。09:00 公網原時點沒有認證到訊號、觀測兩次 HTTP 503；原引擎當天只提交 Factorized 和 Unit MGDA，另外六模式沒有可認證提交。14:58–14:59 主機重啟，收盤觀測 `missed_arm`，不能回填成原時點通過。
- **全年曲線。** 夜間瀏覽器量到一筆全年分鐘請求 HTTP 504、90.34 秒；相同路由本機首位元組 50.35 秒，其中建置 50.34 秒。分析發現持倉估值的 11 個日期範圍在每個新程序反覆解碼訂單、成交與事件。合併解碼曾使欄位表示改變，校驗確實攔下 2,700 個點的差異，未部署。最終版保留原本逐範圍解碼，按移轉已驗證的帳本譜系、日期位元組範圍、模式及解碼器版本保存小型校驗結果；其他日期追加可重用，晚到補登與不相容改寫須重算。固定同一份資料、清空程序索引後，[建置 39.539 秒 → 1.185／1.169 秒](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/annual-economic-proof-benchmark.json)，另外約 2.5 秒用於完整公開回應編碼；672,664 個點和公開回應 SHA 完全相同。這是有／無磁碟校驗結果的比較，非清空 OS 快取或證明不存在外部網路延遲。
- **回應競爭。** 第一版精確正式封裝重現三項失敗：在相應 API 讀取護欄外提前取得其他資料的版本，會把換版競爭直接轉為 503。第二版只更新公網閘道及估值證明，改成在原有有界重試中取得對應讀取版本；僅允許同所有者、同查詢而且先前已核驗的短期回應，初次無資料仍回報等待。精確封裝 [335 項通過](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/reader-qualification-v2.json)，未包含其他開發變更或交易引擎。
- **補件所有者。** [TX 實際讀回](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/tx-source-and-grid-readback.json)確認 12/04、12/07 各 270 點。失敗的即時擷取不再一律攔截獨立歷史下載收據，仍須核對實體合約、預期到期日、來源 SHA 及首分鐘；日期按已驗證連續前綴補進，不跳過中間缺口。12/08 仍 0 點，原取得器回報 Windows 實體容量低於 64 GiB，未發下載請求。原 FinLab 的十組 12/07 分區已取得，來源狀態仍為 `downloaded_unverified_for_pit`，不是可追溯的成交驗收。
- **未結案。** 六個模式仍有 458 筆舊部位、99 筆待處理模擬委託；原日對帳需同一金融世代的獨立讀回。最新的 Factorized／Unit MGDA 估值候選已建立，但提交世代變動／獨立重算結果不符使它們未套用；1 億模式仍缺跨日估值。Discord Gateway 正常與盤後四模式維護失敗分開記錄。公網換版與下一交易日的真實更新皆需各自留下收據，不以隔離測試代替。既有每分鐘守護、原下載／分鐘維護與瀏覽器排程保持啟用。
- **公網交付。** [23:50 交付收據](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/reader-activation-v2/activation.json)：只替換公網閘道讀取器，交易引擎、Discord 保持原 PID，未寫正式交易帳本。12/02 與 12/03 的獨立公網測試均核對八模式和三基準的各 270 點，同一頁無重新導覽、無 5xx。這兩個正向歷史控制日不代表 12/08 資料完整，也不替代 12/09 原定開盤驗收。
- **交付後完整功能重測。** [同一公網網址與全年分鐘查詢](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/public-postcutover-full-browser.json)：HTTP 200、TTFB 4.64 秒、下載完成 5.20 秒（8,164,131 壓縮位元組）、伺服器建置 4.33 秒。共 32 項通過、2 項因資料缺口未驗收（1 億 0/270、Factorized 與 Unit MGDA 各 186/270、大台 0/270），沒有 API 5xx、重新導覽或未捕捉頁面錯誤。全年訊號介面仍耗約 11.11 秒；不能宣稱所有請求或真開盤延遲已低於一秒。

### 12/09 盤前續修：先恢復實體配額，再驗原交易日與公網

- [Windows 原生容量與搬移收據](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/storage-readback.json)：桌面的一份 Windows 轉儲與 `C:\app` 的兩份離線安裝包，核對所有者、引用、來源與 E 獨立讀回 SHA-256 後移出，合計 11.55 GiB。支援重用已存在的 E 封存，但來源與 E 的讀回雜湊都須符合固定值；有額外 NTFS 資料串流時拒絕。模擬器匯出檔在確認時已不在原路徑或目前使用者的回收筒，並非本次維運刪除。C 槽在同一原生量測口徑約增 47.75 GiB，這不等同 WSL 客體騰出的空間。沒有刪除系統 WER、原始行情、正式帳本或唯一備份。
- [六模式原日對帳](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/458-original-session-preflight.json)：11/27 的 456 筆及 11/30 的 2 筆在同帳本快照全部取得合法官方收盤價，保留原成交。這是紙上結算的來源證據，不是券商成交。D 槽獨立驗證已由 `stockagent-tw-paper-independent-d-20261209.service` 開始；[進度](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/independent-D-restore/progress.json)未替代完整還原、最新金融世代核對或正式套用。
- [12/08 公網分鐘格](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/public-1208-minute-grid.json)基線：八個策略中五個各 270 點，0050、2330 各 270；Factorized／Unit MGDA 各 186，1 億／大台各 0，同一頁沒有重新導覽、5xx 或瀏覽器錯誤。原維護器產生兩個保留既有成交的估值候選，正式套用仍被 458 筆未結部位／99 筆待處理委託擋住；1 億模式需先驗證 12/07 估值連續性。永豐大台原下載器已通過 64 GiB 實體空間預檢，夜盤保留連線期間仍等待，不另開連線，也不以其他合約或結算價替代。
- 12/09 原公網觀測器於 07:59、08:29、08:44、08:59 開頁，分別核對 08:00 換日、08:30 搶先看、08:45 個股期貨先行版、09:00 現股開盤。每階段以八模式當前交易日的實際發布、同頁更新和 API 錯誤收據驗收，不以排程啟用作為通過依據。
- 續驗分開三項阻塞：① [原委託／成交防重檢查](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/preapply-native-guards.json)在 revision 743570 仍是同一金融指紋、無待提交，通過舊倉防重；正式交換另外要求 WSL 客體保留 5%，實測 101.78 GiB、低於 143.49 GiB 水位，不能以 Windows C 的實體空間來抵。② 1 億模式 12/07 的 2646 是[官方現金增資除權](https://www.twse.com.tw/rwd/zh/exRight/TWT48U?endDate=20261231&response=html&startDate=20261101)，原價格參考與認購條款已有有效分區，並非遺漏現金股利。1,000 股屬 11/27 待對帳計畫；先按原交易日處理，不先假設認購或把權利入帳為現金。③ [期交所原 ZIP 與 Parquet 逐列比對](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/tx-1208-official-trade-readback.json)：`TXFL6` 在 12/08 的 270 個選定分鐘都有成交；只有 108 個分鐘的最後一秒價格唯一，全部沒有買賣盤。這可檢查行情覆蓋，不能用來充當原最佳買價或已發布的正式曲線。
