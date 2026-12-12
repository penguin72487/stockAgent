# FinMind 正式分塊封存、九組版本還原與 E 回存

2026-11-19，Penguin 本機。00:42 前，指定的九個資料集都已完成 D 提交和新舊版本逐檔還原。每組有三個檔案，共核對 27 對原檔。每一版的邏輯內容合計 29.88 GiB。驗收涵蓋原始位元組 SHA-256、長度、路徑和模式，另固定兩份版本清冊與當次實際讀取的物件身分。[逐資料集清冊與驗收時間](../artifacts/data_quality/frozen_sqlite_delta_20261118/cohort_summary.csv)

## 哪些資料使用分塊

FinMind 流量紀錄的正式版本，以前一版私有 SQLite 一致快照為基底。新版資料庫有 996 個 1 MiB 區塊，其中 801 個可重用。兩個控制檔另計。以同樣的獨立壓縮方式單獨編碼這批檔案需要 187,334,160 bytes。本次 D 新增的內容與還原索引合計 35,897,751 bytes，少寫 **151,436,409 bytes（144.42 MiB，80.84%）**。以正式的按需讀取入口分別讀回基底、舊版和新版，兩種封裝的 1,044,144,128-byte 資料庫都還原為相同 SHA-256。[正式讀取端驗收](../artifacts/data_quality/frozen_sqlite_delta_20261118/finmind-production-readback.json)

FinMind 流量庫、Sponsor 佇列、補充佇列與 OpenBB 對應的具名 SQLite 快照已接入原發布流程。來源身分包含資料集、原生備份收據和來源相對路徑。初次切換時，實際新增區塊和索引須比獨立編碼至少節省 15%。每一版的清冊直接列出重建所需的基底與變更區塊。變更區塊以獨立 zlib level 1 串流合成一個不可變大檔，支援從 SSD 暫存依序提交到 HDD。[正式編碼與還原](../stockagent/data_sync/packed_sqlite_delta.py)

本輪九組中有一組採用分塊。其餘八組沿用已有的大型資料物件，重新收攏零散小檔，合計新增 5,257 bytes。包括 FinMind 的 Sponsor 與補充佇列。OpenBB 位於以後的增量發布範圍。資料集登錄、實際採用編碼、完整還原三種結果可分開查閱。[固定九組與原包身分](../configs/data_sync/frozen_sqlite_compaction_20261118.json) [每組正式採用的編碼](../artifacts/data_quality/frozen_sqlite_delta_20261118/cohort_summary.csv)

## 哪些空間已釋出

| 項目 | 結果 |
| --- | ---: |
| 九個新版合計新增編碼 | 35,903,008 bytes |
| 九個舊包配置可回收量 | 0 B |
| 仍受固定舊版引用的九個舊包 | 5.34 GiB |
| 本輪原回收排程另外從三個物件實際釋出的 D 配置 | 80,097,280 bytes（76.39 MiB） |
| 已封閉效能測試另外實際釋出的 D 配置 | 105,926,656 bytes（101.02 MiB） |
| 原 E 回存排程累計已釋出 | 38.45 GiB，577 個物件 |
| 01:11 的 E 剩餘 | 485.21 GiB，1,880 個物件 |

01:15 再從正常讀取位置獨立讀回本輪自動回存的 FinLab、FinMind 兩包。D 上的完整 SHA-256 吻合，原 E 名稱已解除，合計實際回收 E 138,682,368 bytes（132.26 MiB）。當時 E 工作卷可用 64.05 GiB。[本機最終讀回及容量](../artifacts/data_quality/frozen_sqlite_delta_20261118/final_acceptance.json)

其中八個新版已解除對原大包的依賴，FinMind 流量庫的新版繼續引用原基底。九份固定舊清冊各自仍指向對應的原包。原回收程序在解除版本、服務與救援引用後才處理其餘合格候選，並另外記錄最後一條硬連結實際釋出的配置區塊。重試遇到原名稱已不存在且缺乏當次量測時，保留未量測筆數。兩份效能測試封存已各自還原，將三對完全相同的不可變檔案改為共用配置，所有原名稱和版本都可繼續讀取。[固定舊版的引用核對](../artifacts/data_quality/frozen_sqlite_delta_20261118/fixed-reachability.json) [第一對實測](../artifacts/data_quality/frozen_sqlite_delta_20261118/bootstrap_D_result.json) [另兩對實測](../artifacts/data_quality/frozen_sqlite_delta_20261118/secondary-benchmark-result.json)

另以本機兩個封存區的全部已發布清冊核對 D 物件，公開區有 3 個、私有區有 2,433 個未出現在該區清冊，合計 73.75 GiB。675 個物件的 SHA 出現在原救援目錄、準備紀錄或兩者中，其餘 1,761 個在此次搜尋範圍內尚待歸屬。沒有找到可由另一個封存區的現存正式清冊接手的相同物件。刪除仍取決於原操作、替代還原證據、進行中的工作和程序引用。即使這 73.75 GiB 日後全數可回收，以 01:11 的配置計算，整批回存仍差約 411.45 GiB。E 的 247 個未確認物件持續保留。[兩個 D 封存區的盤點](../artifacts/data_quality/frozen_sqlite_delta_20261118/D-manifest-reachability-audit.json) [本機交叉核對](../artifacts/data_quality/frozen_sqlite_delta_20261118/D-unreferenced-classification.json)

## 排程與時間

原儲存 worker 已載入新編碼。九個工作的初次驗證、固定版本、編碼決定與交接均已落盤，中斷時原佇列依固定版本接續。過去 FinMind 每次恢復時會在 1,100 多萬個檔名中排序，再辨識少數 SQLite 資料庫。現在每個目錄列舉一次，只有候選資料庫需要讀取檔頭，保留原有資料庫次序。於 E 上三個實際資料分區作交錯測試，返回的資料庫完全相同。小型 ext4 測試的八個執行緒反而較慢，正式採用單次目錄掃描。[E 分區量測](../artifacts/data_quality/frozen_sqlite_delta_20261118/discovery-final-ext4.json) [worker 與工作流程交接](../artifacts/data_quality/frozen_sqlite_delta_20261118/qualified-discovery-worker.json)

E 回存排程在 D 空間足夠時會自動循序寫入、核對 D、切換讀取位置，再回收對應的 E 檔案。00:47 D 扣除預留後只剩 1.02 MiB。01:11 前，原排程取得回收空間，已自動再回存一包 77.41 MiB。該時點 D 可用 32.01 GiB，扣除 32 GiB 預留後可寫 5.86 MiB，距下一個最小的 8 MiB 封包約差 2.14 MiB。依 12 次本機回存的傳輸量測，整批 485.21 GiB 在容量就緒後，純傳輸約需 1 小時 50 分至 7 小時 17 分。整體完成時間取決於 D 何時實際釋出容量。網站每分鐘更新，分開顯示各組還原、少寫量、本輪 D 回收、原排程累計 E 回收、容量缺口與條件式預估。[全資料監控](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory) [桌面及手機實際讀回](../artifacts/data_quality/frozen_sqlite_delta_20261118/final_public_browser.json) [相鄰兩次公開取樣](../artifacts/data_quality/frozen_sqlite_delta_20261118/public_minute_interval.json)

01:10 由公開 HTTPS 網址驗收桌面與手機，兩者皆能展開九組明細。01:20 直接由運行中的公開網站服務讀回最新 1,880 包及實際回收數值。同次從 Penguin 連到對外網址發生連線逾時，這次最新數字的對外可達性仍待確認。[同次兩個入口的實測](../artifacts/data_quality/frozen_sqlite_delta_20261118/last_public_readback.json)

## 11 月 19 日盤中回存與 D 槽實際回收

Penguin 在 08:49 量到 D 槽可用 31.87 GiB，低於回存程序的 32 GiB 保留量。當時 E 有 1,108 個已登錄封包，合計 311.25 GiB。本次授權讓同一個回存排程在 11 月 19 日盤中工作，每批最多八包。原程序逐包量測 D 空間，完整讀回 D、把讀取路徑切到 D，再回收 E 的舊名稱。交易時段例外依台北日期與本次開機識別自動到期。[清理前量測](../artifacts/data_quality/d_cleanup_20261119/before.json) [排程入口](../scripts/run_authorized_archive_return.py)

| D 槽回收項目 | 實測釋出的配置 | 核對結果 |
| --- | ---: | --- |
| Windows 資源回收筒 | 23,733,551,104 bytes | 32 組回收項目已永久清空 |
| 十月效能測試副本 | 17,342,312,448 bytes | 375 個舊名稱已移除，82 個保留檔合計 7,599,787,885 bytes，逐檔重讀的 SHA-256 全部吻合 |
| 18 份舊編碼工作區 | 27,787,264 bytes | 原清理程序核對來源退役收據、封存版本與還原結果，18 筆完成收據均已對帳 |

三項合計回收 38.28 GiB。回存程序隨即使用這些空間。各筆移除的配置、D 的淨可用量、E 真正釋出的配置可分別核對。[回收筒收據](../artifacts/data_quality/d_cleanup_20261119/recycle-all-profiles-result.json) [測試副本與保留原檔對照](../artifacts/data_quality/d_cleanup_20261119/deduplicated_files.csv) [保留檔完整讀回](../artifacts/data_quality/d_cleanup_20261119/benchmark-final-readback.json) [舊編碼工作區收據](../artifacts/data_quality/d_cleanup_20261119/D-stage-receipt-readback.json) [本輪回存與實際容量](../artifacts/data_quality/d_cleanup_20261119/after.json)

10:09 核對原排程，FinLab 8 包及 FinMind 3 包全數完成 D 讀回、讀取位置交接與 E 副本回收。本輪 E 實際釋出 38.09 GiB，工作卷可用 130.11 GiB。D 可用 32.0003 GiB，扣除原有 32 GiB 保留量後可寫 336 KiB。剩餘 1,097 包共 273.16 GiB，最小包也要 9.73 MiB。原排程已進入容量等待，後續會隨空間釋出接續。247 個未確認物件持續留在 E。[11 筆回存與讀取位置核對](../artifacts/data_quality/d_cleanup_20261119/returned-object-readback.json) [公開面板的容量等待狀態](../artifacts/data_quality/d_cleanup_20261119/public-capacity-final.json)

網站沿用每分鐘的儲存觀測。刪除前核對與實際回收各自計算進度，剩餘小檔的工時同時考慮已處理位元組和檔案數。公開入口已連續讀到相隔 60 秒的取樣。固定封包所需容量超出 D 的可用預算時，面板顯示容量缺口，並保留實際完成的交易進度。[公開面板](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory) [瀏覽器讀回](../artifacts/data_quality/d_cleanup_20261119/browser-live.json) [相鄰兩次取樣](../artifacts/data_quality/d_cleanup_20261119/public-minute-readback.json)
