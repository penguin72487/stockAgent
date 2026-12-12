# D 冷庫容量與 E 回存

2026-11-19 開始處理時，E 有 1,097 個已登錄封包待回存，合計 293,299,539,107 bytes。D 可用 34,225,864,704 bytes，少於原回存程序的 32 GiB 保留量。一般冷區整理在台北時間 03:00–07:00 處理穩定的散裝物件，需有 64 GiB 可用。前一輪清理出的空間已陸續用於回存，這兩個程序原本缺少補充空間的迴路。[上一輪實測](../artifacts/data_quality/d_cleanup_20261119/after.json)

| 工作 | 何時接續 | 驗收 |
| --- | --- | --- |
| 補充 D 空間 | 原回存排程發現本批空間不足即喚醒冷區整理，原冷區計時器也會重試 | 每個不可變物件在原路徑重新編碼，完整比對 SHA-256、長度、修改時間與原檔身分，按 NTFS 實際配置計算節省量 |
| 回存 E 封包 | D 可寫空間足以裝下一包就可開始，既有待提交作業的預留優先扣除 | 原回存程序獨立讀回 D，確認讀取入口已指向 D、無 E 讀者，再回收 E 副本 |
| 整理其他來源 | 可持續產出空間時，新來源封存讓出一批回存所需空間，上限 8 GiB | 舊版本讀回與已提交工作的收據繼續生效。空間已補足或量測過期時解除預留 |
| 顯示進度 | 網站每分鐘讀取本機收據 | 分列 D 壓縮釋出的配置、E 回存的進度及兩卷當下可用量。完成時間取決於實測的釋出速率和回存速率 |

D 上公開和私有封包合計約 2.52 TiB。在實體 D 上對同一份 8 MiB 樣本實測，XPRESS16K 占用 2.57 MiB，LZX 占用 2.25 MiB，前者在這次測試約快三倍。正式排程採用 XPRESS16K，每個封包分別核對。最初一包的配置由 236,134,400 降至 35,545,088 bytes，另外從 WSL 掛載點讀回整包也取得同一個 SHA-256。樣本用來選擇處理順序，全庫可回收量仍須逐包計量。[同樣本比較](../artifacts/data_quality/d_capacity_recovery_20261119/native-codec-qualification.json) [正式物件獨立讀回](../artifacts/data_quality/d_capacity_recovery_20261119/first-production-object-readback.json)

壓縮只使用已登錄回存需求所需的暫存空間。每次重新檢查 D 的實體可用量，在最壞情況可多占一個完整物件的前提下才開始。每個物件獨立寫入交易紀錄，Windows 或 WSL 中斷後會對帳。遺失收據而只看到已壓縮結果時，這一筆只記可讀回，節省量計為零。硬連結、使用中的檔案及由位置索引管理的檔案各自由原程序管理。[回收程序](../stockagent/data_sync/archive_capacity_recovery.py) [Windows 核對](../scripts/windows_cold_tiers.ps1)

現場也發現 FinMind 的原版本程序在搜尋 SQLite 時已檢查超過 1,300 萬個項目，同時持有冷庫需要的版本鎖。新版先完成已登錄的 SQLite 交易，再掃描新出現的資料庫，最後才將該資料集標為已準備完成。回存容量不足時，版本程序會在安全交界讓出整理時間。原定時器、資料庫與接手證據沿用既有工作流程。[版本程序](../stockagent/data_sync/dataset_migration.py) [原 worker 交接收據](../artifacts/data_quality/d_capacity_recovery_20261119/version-owner-handoff.json)

網站每分鐘獨立讀取 E 回存及 D 整理的原始收據。整體工期同時考慮已完成回存的實際速度、D 容量缺口的縮小速度，以及各階段實際需要占用磁碟的時間。頁面標示取樣期間、等待的鎖、當包進度和整批各階段的預估完成時間。若收據過期，已完成量繼續顯示，估時等下一筆有效觀測再更新。[儲存監控](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory)

11:19 台北時間，本輪已核對 11 個 D 物件，配置共減少 4,236,349,440 bytes。原排程完成 6 個 E 封包的 D 獨立讀回和入口交接，已回收 E 配置 3,956,555,776 bytes。E 還有 1,091 包共 269.47 GiB 待回存，工作卷可用 129.72 GiB。D 可用約 32.00 GiB，這已反映回存占用。網站後續每分鐘讀取新收據。[11:19 逐件對帳與容量](../artifacts/data_quality/d_capacity_recovery_20261119/local-progress-1119.json) [回存優先順序交接](../artifacts/data_quality/d_capacity_recovery_20261119/priority-owner-handoff.json) [回歸測試](../artifacts/data_quality/d_capacity_recovery_20261119/production-regressions.log)

## 從 11:21 固定的 1,091 包追蹤

台北時間 11:21:33 的待回存清冊共 289,343,002,928 bytes。用原位置索引、清冊與逐包交易重新核對，將這批固定為 `7d40d7e82e406769ccf5670ba2b85fe20ac1340efccfc3a892b0d0d3c1c9fdab`。網頁的進度分子只計入已在 D 完整讀回、正常讀取入口指向 D、E 舊路徑已回收的交易。247 個來源未確認物件由原索引保留。12:17 的公開樣本與 12:18 的本機對帳均已完成 21 包、30.93 GiB，剩餘 1,070 包、238.54 GiB。同期間 D 重新編碼實際節省 28.62 GiB，E 工作卷可用 156.70 GiB。該次觀測的回存速度為每小時 33.3 GiB，整批預估在當天約 20:01 完成。[基準](../artifacts/data_quality/d_archive_return_20261119_1121/reference-evidence.json) [逐包交接與實體容量](../artifacts/data_quality/d_archive_return_20261119_1121/local-return-readback.json) [同一批公開進度與估時](../artifacts/data_quality/d_archive_return_20261119_1121/matched-public-readback.json)

D 整理會先確認原發布鎖可用才啟動 Windows 編碼程序。有人持鎖時先放開已取得的發布鎖，只等待實際忙碌的鎖檔。每次產出足以回存一包的空間，就放開磁碟鎖並喚醒原回存程序。12:08 至 12:14 的正式收據確認，同一個 Windows 程序分批核對了 3 個 D 物件，實際節省 8.35 GiB，兩次持鎖之間已有 2 個 E 封包完成交接。各批仍分別檢查保留空間、租約和物件身分。[兩個原程序交替工作的逐筆紀錄](../artifacts/data_quality/d_archive_return_20261119_1121/warm-turn-readback.json)

小於 64 MiB 的已登錄封包，沿原交易串流到同一實體 D 的掛載路徑，校驗寫入、同步落盤後再獨立讀整包，最後交接讀取並回收 E。在兩個完整 SHA-256 均吻合的 20–25 MiB 樣本，讀回由 2.21、1.01 秒降到 0.35、0.44 秒。網站按實際大小分組推算後續寫入和核對工時，並將等待時間算入整體預估。[讀回實測](../artifacts/data_quality/d_archive_return_20261119_1121/hash-lanes.json) [各階段估時](../stockagent/data_sync/archive_return_progress.py) [實際網頁連續取樣](../artifacts/data_quality/d_archive_return_20261119_1121/final-public-minute.json) [儲存回歸](../artifacts/data_quality/d_archive_return_20261119_1121/storage-final.log)

12:17 的 D 本機索引已有 314 個待核對的候選，合計 1,030.3 GiB。依各物件取樣估算，可能再釋出 300.2 GiB。每個候選實際通過引用、完整性與 NTFS 配置檢查後，才計入網頁的釋出量。[候選空間估算](../artifacts/data_quality/d_archive_return_20261119_1121/D-candidate-runway.json)

## 從 12:18 的剩餘量核對至 20:01

本機逐包收據與上次公開樣本共同固定了 1,070 包、256,134,852,976 bytes，其中 760 包小於 64 MiB。新的比較清冊身分是 `4207c42dce9012b1e379bbf84ed8df908a5c6e7750cc4d649245fae817200f77`。原 11:21 清冊可追溯。面板每分鐘比較本次工期與上次的 20:01，列出從基準至今與最近約 15 分鐘的實際速度，以及達標所需速度。每一包都要有 D 全檔核對、正常讀取入口與 E 回收的配對紀錄才算完成。[比較基準](../artifacts/data_quality/d_archive_return_20261119_1218/reference-registration.json) [逐包與網頁對帳](../artifacts/data_quality/d_archive_return_20261119_1218/current-readback.json) [公開面板](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory)

| 實際等待位置 | 原程序的調整與驗收 |
| --- | --- |
| 大包持續排在小包前面 | 已開始交接的先完成，其餘依剩餘大小包的件數比例交錯，小包按原資料集與目錄排序。每波至多 64 件並沿用時間上限。兩次讀者檢查都保留，完整參照掃描會先排除無可能吻合的記憶體映射。同一現場檔案交錯測試，單次掃描的中位數由 0.63 降至 0.41 秒，兩版都辨認到刻意開啟的讀取檔案。[現場對照](../artifacts/data_quality/d_archive_return_20261119_1218/reader-abba.json) |
| 重新啟動每一波都要讀舊交易 | 在 C 快取已驗收收據的摘要及檔案身分。每波重新核對 inode、大小與時鐘，變動、尚在執行或只有計畫的交易仍由原件接續。3,337 筆首次索引 8.84 秒，再次核對 0.70 秒。檔案內容、E 刪除與 D 核對均沿原交易。[現場索引測量](../artifacts/data_quality/d_archive_return_20261119_1218/journal-index-benchmark.json) |
| E 重掛後個別台指期封包反覆失敗 | 以本次已查驗的 E 卷與原檔案的持久身分相配對，從開啟到寫完仍核對完整當次世代。先前受阻的 4,103,055,272-byte 封包已在 D 全檔讀回、切換與回收。[原交易對帳](../artifacts/data_quality/d_archive_return_20261119_1218/remounted-E-returns.json) |
| 整理 D、還原已準備的資料與回存 E 爭用容量、租約 | 已預留的提交量與 32 GiB 實體底線一起扣除。D 有空間裝下一個小包時，原整理程序可交棒。回收舊封包的程序僅於真正有空間、且有新鮮短期請求時讓出批次。工作階段與實際進展各有自己的時鐘。預估採用實際已完成資料量、大小包工時與觀測期間可用於這些階段的時間，暫存預留變動與實體 D 空間產生速度各自計量。[四階段連續取樣](../artifacts/data_quality/d_archive_return_20261119_1218/public-minute-readback.json) |
| 本機 SQLite 快照檢查占用 D 版本鎖 | 既有版本工作在同一個操作鎖下完成已登錄的 C／E SQLite 備份、完整性檢查與 SHA，D 發布另回原版本程序。原資料集、操作、嘗試與準備紀錄必須相符。舊 worker 的 19.10 GiB OpenBB 快照已完成原始核對並寫出固定證據。等鎖時可在記憶體充裕時順讀該次 E 快照，一個檔案世代只暖一次，暖讀本身不計驗收。[暖讀測量](../artifacts/data_quality/d_archive_return_20261119_1218/snapshot-readahead-readback.json) [服務測試](../artifacts/data_quality/d_archive_return_20261119_1218/final-storage.log) |

桌面與手機實際顯示同一個基準、剩餘小包、等待原因與四階段預估。估時會隨新的核對、等待和回收速度修正。[瀏覽器驗收](../artifacts/data_quality/d_archive_return_20261119_1218/browser-readback.json)

版本工作在 SQLite 的操作邊界交接後，原 worker 已核對載入版本，既有 workflow、PostgreSQL 與 Temporal 持續運作。D 整理程序若等版本鎖超過前一筆釋出收據的有效期，會用當前仍可處理的確切物件與新鮮的等鎖收據續留本批空間。嚴重缺空間時，可先啟動一個空的 Windows 編碼程序，等原鎖與容量都通過才交付物件。[實際服務交接](../artifacts/data_quality/d_archive_return_20261119_1218/version-owner-drained.json) [容量與租約測試](../artifacts/data_quality/d_archive_return_20261119_1218/funding-admission-tests.log)

14:55:49，D 原程序完成一個 4,094,288,046-byte 物件的原生完整核對，NTFS 配置減少 3,683,328,000 bytes。6 秒後與 14 秒後，E 原程序分別完成兩個小包的 D 讀回、讀取入口交接與 E 回收。新 worker 的工作流程身分與 331 項讀取測試亦已核對。[釋出後自動接回的兩筆交易](../artifacts/data_quality/d_archive_return_20261119_1218/automatic-grant-and-return.json) [最終 worker 驗收](../artifacts/data_quality/d_archive_return_20261119_1218/funding-owner-final.json) [讀取測試](../artifacts/data_quality/d_archive_return_20261119_1218/funding-owner-final-placement-tests.log)

14:59 的網站與逐包對帳均顯示，12:18 後回存並回收 58 包、100.31 GiB，其中有 22 個小包。剩下 1,012 包、138.24 GiB。第二筆 D 釋出收據於 14:59:08 增加 3.62 GiB，兩次合計 7.05 GiB。當分鐘整體預估為 23:29，最近 14 分鐘的實際回存速度為每小時 26.2 GiB。瀏覽器維持同一頁，已觀測到容量與四階段時鐘自動進入下一分鐘。[D 連續釋出收據](../artifacts/data_quality/d_archive_return_20261119_1218/continued-D-grants.json) [同頁自動更新驗收](../artifacts/data_quality/d_archive_return_20261119_1218/browser-autorefresh.json)

14:59 的 1,012 包及其中 738 個小包已登錄為下一個固定比較基準。共用 D 鎖只影響該鎖涵蓋的工作，個別資料集的鎖有獨立等待與延後判斷。相鄰的同資料集小包可共用第一次讀者掃描，每包仍各自完整讀回 D，切換入口後重新核對 E 讀者。八個候選的唯讀三次試驗中，首次掃描由 2.52–2.94 秒降至 0.38–0.39 秒。18:14 後原排程有一筆 2.37 GiB 的 D 釋出，16.55 秒後出現首筆新批次的獨立讀回、交接與回收收據。[逐包對帳](../artifacts/data_quality/d_archive_return_20261119_1459/current-readback.json) [掃描實測](../artifacts/data_quality/d_archive_return_20261119_1459/small-batch-live.json) [D 與 E 自動交接](../artifacts/data_quality/d_archive_return_20261119_1459/grant-to-grouped-return.json) [網站續更](../artifacts/data_quality/d_archive_return_20261119_1459/browser-autorefresh.json)

18:16 的 534 包成為新的固定比較基準。20:20 前後的取樣均餘 327 包，原估時逾時。實際持鎖堆疊為 FinMind 在 E 凍結控制檔，D 整理自 18:14 後未再產生已核對的釋出。擷取原操作與已寫入準備的身分後，舊 worker 接收 SIGTERM 並正常關閉。新版用原操作鎖續跑 E 準備，D 發布與還原仍使用原全域鎖。D 於 20:52:39 重新核對釋出 2.39 GiB，原 E 程序隨後完成第一批小包。當近十五分鐘沒有新的容量收據且回存無法寫入，面板暫停估時。第一筆恢復收據重新開始量測牆鐘速度，原進度和逾時紀錄仍在。Windows 開啟程序時遇到暫時 ENOMEM，原壓縮程序只重新驗證尚未接收物件的空工作階段。[固定逾時對帳](../artifacts/data_quality/d_archive_return_20261119_1816/deadline-readback.json) [原 worker 交接](../artifacts/data_quality/d_archive_return_20261119_1816/version-owner-code-handoff.json) [逐包對帳](../artifacts/data_quality/d_archive_return_20261119_1816/current-readback.json)
