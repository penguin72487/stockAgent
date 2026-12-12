# D／E 遷移修復與盤後實際執行：2026-11-13

所有時間為台北時間。這份報告接續上午觀測，區分完整盤點、後續發布、舊包回收及
NAS 驗收；本機全遷移尚未完成。

## 最近完整盤點與後續進展

13:37:21 的完整盤點涵蓋 1,303 個資料集，未漏盤的資料集數為零：

| 現行主版本格式 | 數量 |
| --- | ---: |
| 新封裝 | 1,198 |
| 舊封裝 | 102 |
| 增量／格式待確認 | 1 |
| 混合主版本 | 1 |
| 無主版本、仍有保留版本 | 1 |

待確認項是 `training-dataset-recipes`，混合項是 `tw-futures`，無主版本項是
`legacy-vast-return-aff69a3b38d8140e5351466a`。未知不算新，也不算已遺失的金融觀測。
這是逐資料集的非原子 metadata 與名稱存在性盤點，不是 payload 全庫還原。

13:45 的原佇列固定快照有 16 個 published 狀態，扣除早已完成的兩個固定來源，
本輪已有 **14 份新的資料集版本**發布。已逐份核對原發布收據及 D 上固定新 manifest
SHA，共 719 個來源檔案、2,661,251,054 logical bytes；這個檔數不是金融資料列數。
其中包括 `tw-public-research-finlab-2014-v4` 及 13 份台股公開、分鐘、隔夜、指數期貨
等歷史研究封存。這些可能與前述完整盤點部分重疊，不能把 14 直接加在 1,198 上。
佇列會輪巡並換批，完成收據持續保留，當前批次項目數不是整庫累計完成數。

- [13:37 逐資料集完整清冊](../artifacts/data_quality/storage_migration_20261113_round2/dataset_archive_inventory.csv)
- [本輪 14 份固定新版本](../artifacts/data_quality/storage_migration_20261113_round2/new_publications_since1330.csv)
- [剩餘項目與原 owner 規劃](../artifacts/data_quality/storage_migration_20261113_round2/remaining_owner_plan.csv)

新主版本已涵蓋 FinLab／FinMind 主來源、台股公開與分鐘、新聞全文、主要加密貨幣及
期貨等。舊引用仍包括新聞／TEJ／FinMind 狀態快照、研究固定版本及歷史回傳。
主版本變新、歷史物件不再被引用、實際配置回收及 NAS 接收各自核對。

13:45:52 公開容量快照：D 可用 **521.83 GiB**；E 原生工作卷可用 **442.41 GiB**、
Windows E 後端 **879.08 GiB**；C 實體可用 **126.71 GiB**，WSL guest 可用
**665.82 GiB**。新包發布會先寫入資料，原 owner 隨後核對引用及回收舊包；全磁碟
淨差額同時包含其他服務寫入。本輪不以原始大小或新包完成數宣稱已釋放多少 D 空間。

## 已修正的實際阻塞

1. **合法資料集名稱被默默略過。** 共用封存格式允許底線、點號與大小寫，
   遷移探索、佇列驗證及部分準備／busy-owner 判讀卻只接受小寫與連字號。
   確認 22 份既有台股歷史資料符合這個問題，合計 1,067 個來源檔案、
   7,784,440,195 logical bytes。現在共用原 `validate_slug`，不正規化或另取別名；
   路徑穿越、前後空白及無效長度仍拒絕。探索合約升至 v10，原 timer 已自然採用，
   本輪的多份真實發布證明探索修正已進入原流程。
2. **封閉研究資料被名稱篩選排除。** 除上午修復的 FinLab 台股固定研究來源外，
   再核對三份已存在的 `archive` 研究封存：`prepared-v5`、`prepared-v3`、
   `runtime-cache`。合計 55,465 個來源檔、40,627,396,797 logical bytes。
   只登錄精確資料集、原來源資料夾與原 manifest SHA；不是開放任意 factorized
   工作目錄，也沒有修改產生器。已驗證它們能經原探索找到；本報告不把候選當完成。
3. **正常略過被網站誤報成失敗。** 原警示將 `Result=exec-condition` 一律視為
   主工作失敗。現在依 systemd 語義區分：已核對的盤中保護顯示排程等待；其他或已
   過時的略過顯示前置條件未通過；真正 failed、停用 timer、過期觀測繼續警示。
   前置條件略過不等於主程式失敗，亦不能推導新的開工或完成時間。
   [systemd 官方說明](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html#ExecCondition=)

網站只在當前已驗證的固定版本上覆蓋 `storage_progress.py`，正式 process namespace
已獨立核對 1,663 個檔案。僅重載公開唯讀 gateway；儲存監控、執行引擎、下載器及
當沖服務沿原程序繼續運行。正式 API 已確認正常略過不再列成主工作失敗。

## 自動執行與剩餘限制

13:30:23，原封裝 timer 通過交易保護；實際 child 隨後串流固定 FinLab 研究資料
到 E，發布新 D head，接續其他歷史來源。其後原 journal 已記錄同一程序內
`attempted=4, published=4` 的連續正進展批次。沒有為查進度另開搬移或刪除 owner。
E 承擔中轉與封裝，D 沿原循序輸出與短交接；容量預留、writer leases、來源 SHA、
CRC、固定世代、研究／服務引用及程序保護全部保留。包大小與波次維持容量導向。

13:24 的非新版本 metadata 規劃共 105 項：13 項被現行 parent 引用、6 項由其他
私有 owner 管理、4 項符合既有測試丟棄政策、54 項仍由其他公開來源 owner 管理、
22 項一般固定來源候選、4 項精確研究候選、1 項 metadata 不可讀、1 項後續 head
已可確認為新。這是當時的分工規劃，會與後來的 14 份發布重疊；保留引用不是死鎖。

實際 journal 仍有 Windows／WSL interop `UtilAcceptVsock ... failed 110` 啟動逾時，
原 I/O adapter 保留有界啟動重試、準備副本與中斷紀錄，來源佇列仍可處理其他項目。
原退休佇列另有缺少舊 manifest 的 metadata retry、現行 pin 及 publication owner
等待；目前不能把它們當成已回收。來源去重候選由原 E 去重流程接手。
沒有強行清 lock、pin、未知副本或改寫收據來把佇列歸零。

最近完整格式盤點本身用了約 5 分鐘 wall time／3 分鐘 CPU。網站每分鐘更新狀態與
容量，完整盤點時間另外標示；metadata 盤點與 Windows 橋接仍有成本，本輪沒有
證明整機已達硬體極限，也沒有使用單一微型測速外推整庫完成時間。
既有逐階段 ETA 只在同一工作有足夠樣本時顯示；後續依賴未齊的總 ETA 維持待估。

來源備份暫停設定、lab203/NAS 新封裝選擇及當地舊包保留政策維持獨立；本輪沒有
新的 NAS ACK，沒有恢復 Vast 備份驗證，也沒有新的 lab203 人工交接需求。

## 驗收範圍

- 最終排程、狀態、監控、封裝及退休語義回歸 **749 項通過，零失敗、零略過**。
- 桌面／手機 Chromium 共 105 項頁面與資料合約檢查通過；純 2D、零 provider 呼叫。
  最終一般前置條件分流另經語義測試、固定 namespace 與正式 API 驗證。
- 名稱相容性及固定研究候選使用微型原串流封裝／原值重建測試；真實來源只做
  原 publisher 的串流處理與固定新 manifest 讀回，沒有額外展開全歷史備份驗證。
- 實際 child 的短取樣顯示仍有 chunk 讀取、9p metadata／路徑檢查及壓縮成本；
  不把單次 stack 當成整機瓶頸比例。一次 metadata 小測因 head 已完成換版、不再有
  原預期的 16 個舊物件而未執行，沒有使用它宣稱加速。
- 初次頁面截圖等待動態大區塊穩定而逾時，已改為有界概覽截圖並重跑通過；
  原資料與功能斷言保留。失敗與後續證據分開保存。

本輪收據、CSV、源碼雜湊與限制見
`artifacts/data_quality/storage_migration_20261113_round2/acceptance.json`。
