# FinMind 剩餘資料、排程與來源工作檔增量化

本輪沿用原 Complement／Sponsor／Free、共享帳號限速、交易日曆、容量守衛及收據。
清冊、程式支援、常駐程序載入、來源讀回與整體歷史完整性是分開的證據。

## 20:15 台北後續：外部重啟恢復與實機排程瓶頸

19:39 WSL 再次由外部重新啟動，boot identity 已改變。第一份廣泛測試因此只留
未完成 log，未計為通過；重啟後重新執行的完整集合為 **604 項通過**。
FinMind 原父掛載曾因開機依賴失敗，後來掛載成功，但原服務的 start job 沒有
重新排入，`Restart=on-failure` 也不會處理這種依賴取消。另有操作程序仍位於
舊 mount namespace，會看見 C 的空底目錄，不能據此推定 E 資料消失。

本輪在 PID 1 的正式 mount namespace 逐一核對 FinLab／FinMind／TEJ 原登錄，
包含 E UUID、原完整 copy proof、父 bind 與 retained children，才啟動原三個
FinMind unit。沒有新增佇列、搬資料或啟動另一個下載 owner。原 parent mount
generator 與持久 drop-in 已補 `Wants` 原 FinMind 三服務，延遲掛載成功時會
重新排入；不改 FinLab 已停用的 general history 或 TEJ 的 Windows 生命週期。
該銜接有 **25 項測試通過**，systemd unit verify 亦通過。

19:54 唯讀清冊的已知剩餘計畫為 **20,138,422 次**，110 個獨立資料集，
受阻、重試及重試耗盡均為零，財報原檔仍是未接線的未知範圍。
見[重啟後全清冊](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/post_reboot_inventory/inventory.csv)。
20:15 再次清點，已知計畫降為 **20,133,428 次**：美股分鐘 20,133,422 次，
台股價格跨來源校驗六次；財報原檔另保留未知分母。美股分鐘本機已存
461,879,181 列，觀測範圍 2025-07-07～2026-11-10；已建待查 10,209 項與
未展開 20,123,213 個候選分開計數。新快照仍沒有受阻、retry 或 retry-exhausted。
目前完整欄位與所有 110 項狀況，請以
[v15 全清冊](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final_v15_inventory/inventory.csv)及
[分階段表](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final_v15_inventory/inventory.md)為準。
19:56 的 CRBU／2026-11-10 新收據已獨立讀回全部 287 列、SHA、ID、日期、
七欄非空數，證明原 owner 有實際續抓，不只 service active。
20:05 的新完整 1,200 次批次耗時 233.75 秒、1,200 次全部接受、零失敗，
折合約 18,481 次／小時、官方上限 92.4%；仍是批次量測，不是完整小時或
新 9,600 次整輪的持續吞吐。20:06 狀態曾進入原容量等待，不能把它算成
CPU 排程故障或取消實體容量門檻。

實機選取新日 head 時，舊查詢逐 call 重排約 1.9 萬筆工作，現場單次為
0.16～0.66 秒。第一版多 SQL 索引查詢在記憶體快照快 1.94 倍，但正式佇列
量測反而較慢，該結果保留，不能宣稱成功。第二版將六個有序 cohort seek
合成一個 SQL，只對有限 dataset winner 排序；同一正式佇列快照交錯 12 組
比對，中位數由 68.50 毫秒降為 2.64 毫秒，選到的精確 task 完全一致。
這是 **25.94 倍的選取步驟提升**，不是端到端加速倍數；原追新、retry、
derived parent、dataset rotation、未知負 priority 的 legacy fallback 均保留。
第二版 371 項焦點測試通過，與前述 604 項有重疊，不能相加。

原安全重載器在 **20:10** 捕捉到凍結後的原準備期，tasks、object prefetch、
year batch 在途數全部為零，沿既有正常退場處理器交接，已驗證存活 owner
採用 **dispatch v15／JSON v24**。原收據抽樣保留，受保護服務 invocation 也未改變。
20:14 再由獨立程序讀回新版本 IHI／2026-11-10 的 390 列，全部 SHA、ID、
日期、欄位非空數及新 pipeline fingerprint 均吻合。

新版本首個完整 1,200 次批次於 20:14 結束，耗時 **222.71 秒**，1,200 次均接受、
零失敗；折合 **19,397 次／小時，官方上限 97.0%**。20:14 的最近一分鐘為
333 次（折合 19,980 次／小時、99.9%）；20:15 真正滾動一小時只有 8,789 次，
包含本次外部重新開機與換版停頓，不以短窗外推冒充完整小時吞吐。
9,600 次完整自然週期仍未完成新 fingerprint 的估時校準，不能宣稱硬體極限
或保證全歷史完成日。全來源工作檔的純增量遷移亦仍未完成，界線見下節清冊。

原公開 gateway 已再更新同樣三個選定排程模組，存活 Python 的唯讀 namespace
核對通過；1440／1024／390 三種寬度實測通過，沒有 JS 錯誤、橫向溢出或
瀏覽器對 provider 的呼叫。網頁顯示的是原 owner 的進度，不另外抓資料填畫面。

證據：[原 unit 恢復](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/post-reboot-canonical-recovery.json)、
[新來源及流量讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/post-reboot-source-and-traffic-readback.json)、
[實機單 SQL 量測](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/single-statement-native-selector-benchmark.json)、
[原 owner v15 交接](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/single-statement-runtime-adoption.json)、
[v15 新來源獨立讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final-v15-source-readback.json)、
[v24 完整批次](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final-v15-batch-readback.json)、
[最後網頁驗證](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/browser-final-v15/browser_acceptance.json)。

## 19:26 台北讀回：FinMind 已恢復，原生工作檔全來源遷移尚未完成

WSL 在 12:09 左右由外部重新開機後，新的完整實體容量查核於 5.17 秒通過。
原 Complement／Sponsor 於 15:24 後恢復實際下載，Free 亦已恢復原服務。
不是僅憑 `active`：下列資料均有下午的新來源收據及獨立 SHA／欄位／筆數讀回。

| 驗證或剩餘範圍 | 當次結果 |
| --- | --- |
| 官方清冊 | 110 個獨立資料集；含 owner 別名的面板列不重複計算 |
| 帳號上限 | Sponsor Pro 20,000 次／小時；全部原下載器共用 0.18 秒 pacing 與原滾動配額帳本 |
| 近期吞吐 | 5 分鐘 1,632 次，折合 19,584 次／小時，為上限 97.9%；不是完整小時持續吞吐保證 |
| 19:21 配額取樣 | 滾動一小時 16,261 次；包含換版、發布視窗與實際下載，不將短窗外推當成已用流量 |
| 已修復的美股分鐘失敗 | 原 1,280 項全部得到結果：673 項非空、102,789 筆；607 項來源空回應；無殘留失敗 |
| 盤後定價 | 17:44 快照已取得 2004-12-24～2026-11-11、63,712,804 筆，本輪已建候選查完；不是每個標的每天都有交易 |
| 券商集中度 | 新接入來源已完成本輪逐 ID 查詢；空 ID 與非空 ID 分列，不由此證明歷史股票宇宙完整 |
| 借券費率 | 17:44 快照已查 2,792 個日期：2,562 個非空、230 個來源空回應，共 97,898 筆；19:21 來源今日仍空，19:26 再查，已修正原本錯等 90 天的問題 |
| 大型選擇權失敗修復 | 10／10 項均重新取得；獨立全檔讀回 7,602,032 筆，全部 SHA、期權 ID、日期及非空數吻合 |
| 台股每日價格 | 17:30 發布視窗後已取得今日 55,995 筆；另有六次次要跨來源校驗，按原必要資料優先政策等候配額 |
| 美股分鐘線 | 19:21 尚有 20,141,300 次已建工作／歷史搜尋候選，已存 461,231,435 筆、首末 2025-07-07～2026-11-10；不是已證實缺少的分鐘筆數或來源最早日 |
| 財報／年報原檔 | `TaiwanStockFinancialReportFile` 尚未接上 binary downloader；保留未知分母，不當作完成 |

完整可排序清單：[110 個資料集 CSV](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/latest_release_inventory/inventory.csv)、
[分階段及限制](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/latest_release_inventory/inventory.md)。
19:21 當次已知規劃小計為 20,141,307 次，另含六次價格校驗及一次黃金到期追新，
未包含財報檔案的未知工作範圍。該快照沒有受阻、重試或重試耗盡工作；
空回應仍是來源觀測，未列為歷史已證完整。若完全不計
未來追新、重試、傳輸與容量等待，單以 20,000 次／小時換算約 42.0 天；這只是
固定查詢計畫的配額下界。新查詢形狀尚缺長期完整週期量測時，ETA 保持未知。

美股分鐘規劃使用 18,985 個已知 ID。尚未展開的原始日曆候選為 29,342,110 次，
扣除既有官方美國現貨日曆的 9,199,912 次及已建最新日期的 18,985 個鍵後，
仍有 20,123,213 個未建候選；已建且待查的 18,087 項另計，兩者不重複。
不再把這些休市日算成缺資料或另行呼叫。
早收盤仍是開市；遇來源非空反證或日曆證據撤回，原 owner 會撤銷排除並恢復搜尋。
來源時間戳日期和台北日曆分開，台灣現貨休市規則不套到海外或期貨夜盤。

### 排程與真正部署

順序是到期追新／有限優先查詢、主要歷史／日資料／財報／總經／新聞、
台股分鐘、期貨分鐘、分點、權證分點、台股逐筆、期貨逐筆、選擇權逐筆、
價差逐筆、美股分鐘，最後才是剩餘跨來源校驗。
19:15 原 owner 已採用 dispatch v13／supplemental v9。對按日來源，先為各已知
ID 建立最新已到發布時間的日期，舊歷史 cursor 與中間漏查日仍保留；同一個鍵
已完成時不因重啟或歷史 cursor 走到該處重抓。最新日工作窗與歷史 128 項工作窗
分開計數，不能再把最新日延到幾年前歷史跑完後才查。
19:25 獨立程序已讀回 ACKY／2026-11-10 的新資料，全部 SHA、日期、ID、七個
欄位非空數與七筆列數吻合。首次驗證誤把讀取會改變的 access time 納入整個
stat 比較；改用 inode／size／mtime／ctime／權限／owner／nlink 後通過，
原失敗保留，沒有將驗證程式的問題當成來源毀損。

全市場按日來源在最近非空日期之後仍回空時，最新應發布日每五分鐘再檢查，
較早仍未發布的日期每小時檢查；發布時間以前等待原發布鐘點。原本歷史空日的
90 天時鐘，只在有精確原工作與來源 watermark 證據時縮短，前態另存 journal，
不修改原收據、重試次數或 terminal state。不將這個規則套到每檔未知美股，
也不把空回應當成零交易或捏造完成。
歷史順序是工作優先權，不是讓整個帳號停等的屏障：前一階段冷卻且有限工作窗
已滿時，獨立可執行的後續工作繼續；原重試時間、來源欠帳及追新插隊均保留。

四個完整舊週期的準備／收尾時間中位數為 29.03 秒。原本每 1,200 次就重做
一次，現在一輪最多 9,600 次，內部仍是 1,200 次的有界批次、16 個下載連線、
兩個寫入者與 1 GiB 回應記憶體上限。不是增加官方流量上限或取消逐請求守衛。
只按 0.18 秒 pacing 計算的開銷模型約由 11.85% 降為 1.65%；這是模型，
完整新週期效能仍須實測。新設定已由原 owner 在 17:59 的零在途交接採用，
18:03 的新設定批次已實際完成 671／671 次請求、零失敗。

新版每輪長度也納入吞吐 fingerprint，舊 1,200 次週期的速度不冒充新配置估時。
發布視窗與跨 owner 等待另記實際耗時；未量測、未接線與失敗重試的完成時間
保持相應條件，不把 HTTP 發出數當作成功完成數。

原公開 gateway 另外更新固定 source overlay，並獨立核對存活 Python 的唯讀程式
namespace、原 owner API 的 history-order v2／applied。桌機 1440、平板 1024、
手機 390 三種寬度實測通過，沒有橫向溢出、JavaScript 錯誤或瀏覽器 provider 呼叫。
最初的 browser verifier 同時要求「條件試算」和「未知模型」文字，已修正這項互斥
驗證；原失敗仍保留，沒有把產品正確顯示的條件日期改成錯誤的未知值。

部署與效能證據：[新版排程交接](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final-work-conserving-runtime-adoption.json)、
[週期開銷模型](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/cycle-overhead-model.json)、
[9,600 次配置交接](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/amortized-cycle-runtime-adoption-r2.json)、
[最新日與空回應時鐘交接](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/latest-release-runtime-adoption.json)、
[新資料獨立讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/latest-release-independent-readback.json)、
[網頁真實瀏覽器驗證](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/browser-latest-release/browser_acceptance.json)。
原 gateway 的最新三個排程模組亦以選定 source overlay 更新，存活 Python 的
唯讀 mounts 已獨立核對；不依賴重啟便會讀取工作目錄的假設。
最後交接期間當沖服務由其自身既有失敗重啟機制改變 invocation；本輪沒有向它送出
停止或重啟命令，因此不把該次 `protected_service_identities_unchanged: false` 改寫成成功。

### 從源頭修復的問題

1. **美股分鐘線不是來源 schema 壞掉。** 舊 E 搬移把美股分鐘歷史三個子樹保留為
   C 的唯讀 bind。原來 API 成功後仍向這個子樹 mkdir，才被統稱為
   `storage_or_schema_error`。保留舊掛載，原 owner 改把新增物件、收據與收據歷史
   寫入 `complement/working_incremental_v1/`。新子樹禁止 symlink 或跨裝置導向，
   不取消 E 實體容量門檻。ARVN／2026-10-27 的 220 筆已獨立讀回。
2. **借券費率的 end_date 被來源默默忽略。** 2026-11-10 單日有 133 筆，但
   11-09～11-10 的回應只有 11-09 的 385 筆；跨一年、五年、全歷史也只回首日。
   因而退役舊「一筆完整歷史」查詢形狀並保留原收據，v8 改成一天一次全市場，
   沒有展開成股票乘交易日。清冊文字、API 接受參數與真正涵蓋範圍分開驗證。
3. **核心 lazy frontier 不能被忽略。** 核心資料的有限工作窗排空後，原 owner
   優先補同一歷史 cursor；來源在冷卻且工作窗已滿時讓其他工作使用配額。
   狀態預覽保持唯讀，沒有額外 master/API 掃描或一次展開幾千萬個工作。
4. **大筆選擇權回應保留串流路由。** 已出現 `response_size_limit` 或已有串流
   marker 的精確工作，不能再次進入 64 MiB JSON 平行池；仍由原 serial handler
   送交既有 bounded Arrow 串流。不是調大 Python JSON 上限。
5. **可選完整性快取不只看 manifest。** 快取必須綁定實際完整 member 清單、
   每一個 inode／ctime／mtime、原收據、來源根與當日驗證週期；member 缺失、
   更動或快取清單截短都觸發重新驗證。實際訓練讀取仍走完整 source fence。

來源新讀回：[台股新表與海外價格](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/post-boot-source-readbacks.json)、
[分鐘工作區獨立讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/us-minute-working-increment-readback.json)、
[1,280 項修復結果](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/readonly-minute-recovery-followup.json)、
[大型選擇權逐筆全檔讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/option-stream-recovery-readback.json)、
[借券費率區間反例](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/borrowing-fee-range-acceptance.json)。
修復操作曾在 queue 已完成、原服務也已恢復後，因 inactive unit 的清理 thaw 回傳非零；
原錯誤收據保留，正常退場競態另已修正並測試，沒有將它隱藏成一次全成功命令。

### 工作檔增量化的實際界線

六個正式 history writer（US／UK／Europe／JapanStockPrice、券商集中度、法人長表）
沿共用不可變 512 列 parts；未變 part 不重寫，修正只寫變動 part，receipt 固定
sealed generation，schema 演進另立有型別的 namespace。借券費率改用按日不可變物件，
舊的單列 history 仍保留作為錯誤查詢形狀證據。

共用讀者已補欄位投影、逐批讀取及完整邏輯 footer；FinLab 的本機下載判斷、
欄位／單位讀取、研究正規化與部分正式 staging 入口已接上。原值、null、負值、
負零、metadata 與發布時鐘不改變；只有讀者支援，尚未啟用 FinLab 全表 writer。
封閉的 `generation_<SHA>.json` 也須展開全部 members，不能只對 live manifest
展開而漏掉舊版的實際內容引用；新增測試同時檢查指標前進後的舊版與 member 毀損。
另外修復 moving head 與 sealed archive 共用 inode 的問題。新 writer 只將有界的
小型 head metadata 獨立持久化，原始 Parquet parts 仍共用；新版 head 前進不再改變
正在讀取的舊 archive ctime／nlink。舊 hardlink 只接受「同 inode／原權限與內容、
恰好少一個 link、新 head 已是另一個 inode」的過渡，並重新核對完整 archive SHA；
live pointer、更動 member、不同內容或其他 metadata 變更仍拒絕。

**33 個來源的原生工作檔純增量遷移仍未完成。** 尤其 FinLab 寬表的正式 writer、
串流大表與剩餘讀者／冷庫 inventory、TEJ／Yahoo／部分 crypto current 檔仍需
逐項完成 producer 與 consumer 交接。共同 v2 版本／8 MiB 去重區塊不能冒充
這項原生遷移。原始資料、舊版本與冷庫沒有因本輪改寫而刪除；
[逐根清單](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/all_source_workspaces.csv)
保留未完成項目，不能把本報告或程式支援當作 NAS／退休驗收。
清冊另補 73 個來源／讀者程式的固定 SHA 與 421 個靜態寫入呼叫候選：
[工作檔寫入點](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/all-source-native-write-points.json)。
這是後續 producer／consumer 審核入口；寫入點可能包含衍生物、暫存或控制檔，
不能僅憑函式名稱宣稱它們都會重寫原始歷史，也不能直接授權刪除。

後續依原 owner 完成：FinLab 寬表／串流表與剩餘 consumer；TEJ 與各交易所的
current views／原始 shards 分工；Yahoo／外匯／公開觀測表的整表重寫；再逐根
核對首次轉換、追加、來源修訂、舊版讀回及冷庫精確恢復，最後才交接退休判斷。
初始底本、來源修訂與不同 schema 不是可任意合併的重複資料。

驗證範圍：排程／原生讀寫 foundation 原有 1,232 個不重複案例保留通過紀錄。
最後對相同穩定程式重跑最新日優先、歷史連續 cursor、同鍵不重抓、發布後空值
追查、優先查詢、日曆、配額、分片、舊版並行讀取、FinLab／FinMind typed reader
與完整性快取，共 **601 項通過**；84 份程式／設定／測試的 SHA 與 JUnit SHA
在讀回時仍符合交接驗收。
此集合與先前驗證重疊，不能相加成新增案例，也不是全專案測試或全來源遷移完成。
來源程式交接、網頁固定 namespace 及完整週期效能仍各自核對；
本輪操作性安全交接會中斷當下的效能週期，該不完整週期沒有被登錄成成功容量樣本。

以下保留早上阻塞與實作基線；其中「目前」均指各段當時的觀測，以上午為準的
零吞吐及 disk_guard 已由本節的下午新來源讀回取代。

## 早上清點與實作基線

重新比對 [FinMind 官方資料字典](https://github.com/FinMind/FinMind-MCP/blob/master/knowledge/datasets.md)，
共有 **110 個資料集**，原登錄 106 個確實漏了四項。此次補入三個表格來源，
財報檔案則明確列為尚未接上下載流程，不能算已取得：

| 資料集 | 官方歷史起點 | 本輪接線與查詢形狀 |
| --- | --- | --- |
| TaiwanStockAfterHoursFixedPriceTrading | 上市 2004-12-24；上櫃 2011-01-03 | Sponsor 原 owner，每日一筆全市場查詢；週一至五 15:00 發布視窗 |
| TaiwanStockDayTradingBorrowingFeeRate | 2015-06-01 | Complement 原 owner，一次全市場歷史區間；18:00 是輪詢政策，未宣稱官方精確發布鐘點 |
| TaiwanStockBrokerDailyConcentration | 2021-06-30 | Complement 原 owner，每個既有股票 ID 一次完整區間；21:00 是輪詢政策，保留後續追新 |
| TaiwanStockFinancialReportFile | 財報 2013Q1；年報 2013 年度 | PDF／早期 Word；需 company/year/quarter/category 檔案任務，尚未實作，不送錯誤的 JSON 表格查詢 |

新表格的程式接線不等於常駐 owner 已載入或實際取得。
盤後定價保留「張／外幣 ETF 特定交易單位」的原始值與明確單位標記，
缺少當日交易單位證據時不產生假股數；集中度與 InvestorBorrowedShares 已明記為股。
新兩項完整歷史接上既有 storage v3 分片寫入路徑，沒有為它們另開下載器。

[最新完整清冊](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/accepted_inventory/inventory.csv)
包含所有資料集首末觀測、筆數、流量、待辦、重試與未知範圍。
新版清冊 v6 對原 owner 尚未建單的來源顯示 `awaiting_owner_seeding`；
未知剩餘工作保持 null，不把零個工作誤當全部完成。可重建的清冊輸出保留原子替換，
取消這份監測報告的額外磁碟 journal flush；來源物件與收據的持久化並未放寬。

11:00 前後的四項新來源都沒有已下載首末日與筆數。
當前已知工作小計約 **20,177,989 次**，其中 20,174,292 次是美股分鐘線；
這個小計尚未涵蓋三張新表的未建單範圍與財報檔案，不能當完整分母。
最新官方字典將 USStockPriceMinute 的 end_date 列為 optional，與 2026-10-07
的實測 HTTP 400 有衝突；清冊已標示需要重新核對。尚未得到新區間回應與逐日
多重集合相等證據前，保留舊查詢形狀。下方 42 天只屬固定舊計畫的配額下界。

## 上午執行期阻塞與安全邊界（下午已恢復下載）

兩個原下載服務目前皆回報 `disk_guard`；Complement 最近可核對的來源成功仍是
2026-11-11 **09:58:36 台北**的 AJUL 日線，不能宣稱最新程式已滿速恢復。
滾動一小時取樣曾只有 6 次，距帳號 20,000 次上限很遠。

已直接讀取執行緒 stack：原容量執行緒停在 Windows PE 啟動，獨立唯讀查核另停在
Windows 路徑的 resolve/open；核心等待為 `p9_client_rpc`。Linux 本身仍可產生狀態，
但無法取得新鮮 Windows backing 容量。無在途 provider claims 的檢查已通過，
然而 systemd freeze 無法在阻塞執行緒下完成；原安全換版入口回報
`deferred_no_safe_idle_window`，沒有強殺、刪鎖或假造容量成功。
暫時獨立的唯讀 drvfs mount 嘗試亦逾時；沒有取代、卸載原正式掛載或重啟 Windows／WSL。

已實作並測試的 native 唯讀查核程式使用同一 GUID、登錄路徑與 DriveInfo 檢查，
健康時 legacy 27.70 秒、compiled 8.75 秒，其他 compiled 樣本為 4.08～17.45 秒；
不是硬體極限或壅塞時的保證。現場 9p 路徑後續阻塞，因此暫停這個可選加速器，
保存其 descriptor/history，讓讀者回到原本的完整 native guard；沒有沿用舊可用容量。
最新源碼的 quote／pipeline v21／新清冊換版仍須在原安全邊界完成並補新來源收據。

**後續讀回：**最終一次原入口已成功取得 frozen zero-claim 邊界並送出正常結束訊號，
20 秒的觀測窗口內尚未退出，原收據因此保留 `graceful_stop_not_yet_exited`。
其後 journal 證實原程序以 130 退出、由既有 Restart=on-failure 啟動新程序；
新 worker PID **2827342**、invocation **c670e0835b864326b5e688afbc12adcf**。
11:24 的獨立 `/proc` 出生身分／boot／cgroup 讀回通過，舊 PID 已消失，
但來源狀態仍是 disk_guard、最後來源成功仍是 09:58，不能把程序交接算資料恢復。
見[新程序獨立讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/final-runtime-followup.json)。

在這個阻塞解除前，不能保證整體完工日期，也不能以增加 workers 或重送請求
解決物理查核缺證。所有來源原生工作檔的完整遷移亦尚未完成，見下方 33 根清單。

## 已驗證範圍

- 來源／排程／分片格式的既有 541 項基線、136 項執行期與 native 相關檢查已通過。
  新清冊與來源的 202 項回歸有 200 項通過，兩項舊清冊數量預期已修正，後續 46 項
  檢查通過；清冊未建單／唯讀與輸出另有 3 項通過。各集合重疊，不直接相加。
  依 testcase 身分合併、以後續通過結果取代兩項已修正的失敗後，共 **701 個不重複案例**
  有通過證據；原失敗報告保留，這不是一次完整全專案測試或來源全部成功。
- 已由獨立程序讀回 AJUL 594 列、2 個 sealed parts，全部 SHA／世代／欄位非空數吻合；
  收據來源取得時間是 09:58:33，不冒充後續換版的新抓取。
- [完整獨立讀回](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/existing-native-history-readback.json)、
  [官方清冊差異](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/official-catalog-comparison.json)、
  [安全換版延後](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/current-owner-reload-r2.json)。

## 清冊基線

2026-11-11 08:32 台北的唯讀清冊共有 **106 個獨立資料集**。
完整欄位包含主責 owner、設定搜尋首日、實際首末觀測日、已存筆數／bytes、
待辦、尚未展開候選、在途、冷卻及重試耗盡；見
[全部資料集 CSV](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/finmind/inventory.csv)、
[尚有工作的清單](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/finmind/incomplete_for_ranking.csv)。

| 基線項目 | 數量／範圍 | 應如何解讀 |
| --- | ---: | --- |
| 已登錄資料集 | 106 | 不以面板 owner 別名重複計算 |
| 當前規劃請求 | 20,178,046 | 已建工作與未展開候選，不是已證缺少的資料筆數 |
| 美股分鐘線 | 20,174,292 | 幾乎全部剩餘長期搜尋量；其中 20,174,036 尚未展開 |
| 其他資料集 | 3,754 | 含到期追新及 6 次校驗，會隨發布日曆變動 |
| 當前規劃為零 | 84 個資料集 | 不能解讀為所有歷史、商品生命週期及修訂均已驗收 |

美股分鐘線設定從 2021-04-28 搜尋，本機基線最早實際觀測是 2025-07-07，
最後是 2026-10-26。逐股逐日候選包含未知存續期間；不能用目前主檔或 IPO 年份
直接刪掉舊代號／舊日期。其餘較大的追新規劃包含 USStockPrice 882、UKStockPrice
851、JapanStockPrice 850、EuropeStockPrice 489，完整首末日期以 CSV 為準。

[官方方案](https://finmind.github.io/Pricing/)及本機帳號取樣均為 Sponsor Pro
20,000 次／小時；共享均勻請求間隔為 **0.18 秒**。若保留目前逐項搜尋形狀，
且完全不計新追新、保護時段、重試或傳輸，20,178,046 次需要約 **1,008.9 小時／42.0 天**。
這只是此計畫的配額下界，既不是已證明的全域最少呼叫，也不是承諾的完成日期。
新版管線必須累積完整成功週期後，才可用其實測值更新中間／保守估時。

## 排程與效率修正

1. 先做實際到期追新，再做已登錄的有限查詢，再做必要歷史與最後的校驗。
   僅預留當前發布時窗內的具名需求，不將每小時預留累加成整日閒置額度。
2. `finmind_shared_priority_pacing_v1` 對真正等待送出的請求排序：追新、有限查詢、
   背景。所有層共用原帳號 pacing state 與 provider cooldown；已在途的工作正常排空。
   空的優先層不保留時槽，解析或存檔較慢不會鎖死其他可用請求。
3. 只有兩個常駐 owner 的載入 SHA、PID、程序出生及 boot 身分均吻合，才解除
   舊的「任何追新待辦都阻擋背景」屏障。過期用量、讀不到排程、實際配額不足或
   物理容量不足仍不派工。
4. 海外日線的不同商品原本被排除在平行池外；現在共享同一個逐商品歷史 handler，
   可重疊抓取。每個 ID 事先保留最多兩次請求，以涵蓋還原權值變更觸發的完整重查。
   原 owner 選擇更正範圍、確認收據及提交 SQLite；沒有第二個下載器。
5. Windows backing 檢查較慢時，等待同一個檢查並保留已完成的派工準備，不再反覆
   重掃、拆掉 worker pool，再等下一輪。樣本仍從實際檢查開始計齡；沒有放寬 30 秒
   新鮮度或物理保留量。本機獨立 native 取樣為 13.53 秒，當次 E 實體可用量約 1.39 TB。
6. 權限拒絕清冊原先即使零筆，也掃過全歷史 covering index；現場唯讀樣本為
   3.13 秒。原 queue owner 加入只涵蓋拒絕項目的 partial index；不改 task 狀態。

## 資料與工作檔契約

海外日線刷新契約升為 **v4**：普通完整或重疊回應未回傳舊觀測，不足以證明刪除；
保留已驗證舊值，新觀測覆蓋相同日期。只有明確的來源更正範圍允許刪除。
沒有插值、補零、改時間或將缺值當成真實交易。

US／UK／Europe／JapanStockPrice 的 `id_history` 工作檔採 storage v3，沿用共用
`ordered_row_parts_parquet_v1`：

- 每個 ID 用固定 512 列的不可變 ZSTD parts；未變的 parts 共用原檔案，不寫新的全歷史副本。
- 新資料只寫尾部受影響 part；更正只重寫受影響 part。相同表直接沿用原 pointer inode。
- 每份收據固定一個 sealed generation，保存原始 schema／值／null／順序；舊世代與
  舊版單檔仍保留。讀取使用 `read_baseline` 或 `partitioned_parquet.read_table`，不能
  `glob` 所有版本後相加，也不能把 manifest 當單一 Parquet 開啟。
- 收據的 `parquet_size_bytes` 是所指檔案本身大小；v3 另有 `logical_payload_bytes`、
  `new_payload_bytes`、`written_rows` 和 `reused_rows`，分開記錄邏輯範圍與實際增寫。
- manifest 的單檔 cache 不可掩蓋 member 更動；每次來源讀取仍驗完整成員 SHA、
  schema／筆數及前後世代。來源容量守衛保留，新增 serializer write budget 約束寫入量。

這是原 owner 取得新回應時逐項換入的來源格式；沒有宣稱所有既有歷史已轉換，
沒有刪舊 payload，也沒有將冷庫發布或 NAS ACK 當成本機轉換證據。

## 全來源工作檔清點

[33 個來源根目錄清單](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/all_source_workspaces.csv)
及[原版面配置觀測](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/all_source_layout.json)
分開記錄版本層與原生工作區。基線只有 news／CFTC 的既有固定範圍附有原生遷移收據；
其他來源部分已使用不可變日分區，但不能據此宣稱整個工作區已驗收。

**所有來源工作檔純增量化仍未完成。** FinLab 一般寬表仍有整表版本，Yahoo 與部分
crypto／public current 檔及相容讀取路徑仍需逐項接上原生增量格式。D 的檔案／chunk
去重不會自動解決這些 producer 重寫。不得只改清冊文字或全域開關冒充完成。
下一階段沿原 `all-dataset-incremental-layout-20261016`，按 CSV 的 producer／reader
邊界換版，先證明原值重建與正式消費者相容，再由原 owner 依當前引用證據處理舊檔。

## 錯誤與驗收證據

初始 queue 聯集還有美股分鐘線 1,280 項重試耗盡、256 項失敗，均為不夠具體的
`storage_or_schema_error`。另有逐商品期權日線 49 項 response_size_limit／1 項 HTTP 504，
及期權 tick 10 項 response_size_limit；其中部分是獨立逐商品校驗角色，不應因主責
whole-market 任務完成而隱藏。見[原錯誤分組](../artifacts/data_quality/finmind_incremental_workspaces_2026-11-11/errors.json)。
新增本機錯誤診斷只記錄 exception 類型、檔名、函式及行號，不存任意錯誤訊息、
locals、金鑰或來源本文。已用原優先查詢入口登記一項現有失敗工作供新版 owner
核對；登記本身沒有來源呼叫，沒有重開終止項目。

已完成 541 項來源／排程／增量格式測試，以及後續 107 項容量／正常退場測試
（有重疊，不能相加為唯一測試數）。這些不是全歷史、全來源部署或 NAS 還原驗收。
常駐載入、最新來源獨立讀回、實際吞吐量及尚未修好的來源錯誤，應以同一證據目錄
後續收據更新，不能從服務 active 或一次 HTTP 200 推定。
